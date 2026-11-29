#!/usr/bin/env python3
"""watchdog + tantivy-py 后台索引服务。

只监听启动后发生的新建/保存/删除事件，不执行启动全量扫描。
同一时间只允许一个实例持有索引 writer。
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path
from queue import Empty, Queue

import tantivy
from docx import Document as DocxDocument
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer


LOGGER = logging.getLogger("core_indexer")

SUPPORTED_SUFFIXES = {".txt", ".sql", ".docx"}
IGNORED_DIR_NAMES = {
    ".git",
    ".idea",
    ".vs",
    ".codebuddy",
    ".search_index",
    "__pycache__",
    "bin",
    "dist",
    "build",
    "node_modules",
    "obj",
}
TEXT_ENCODINGS = ("utf-8-sig", "utf-16", "utf-8", "gb18030", "cp1252")

PATH_FIELD = "path_key"
DISPLAY_PATH_FIELD = "display_path"
FILENAME_FIELD = "filename"
FILETYPE_FIELD = "filetype"
CONTENT_FIELD = "content"
MTIME_FIELD = "mtime_ns"
SIZE_FIELD = "size"

CUSTOM_TOKENIZER = "content_cjk"
MAX_RETRIES = 3


@dataclass(frozen=True)
class Config:
    watch_dir: Path
    index_dir: Path
    lock_file: Path
    log_file: Path
    debounce_seconds: float
    max_file_bytes: int
    max_content_chars: int


@dataclass(frozen=True)
class IndexTask:
    path: Path
    is_dir: bool = False
    attempts: int = 0


class SingleInstanceLock:
    """基于文件锁保证同一时间只有一个 writer 进程。"""

    def __init__(self, lock_file: Path) -> None:
        self.lock_file = lock_file
        self._fh = None

    def __enter__(self) -> "SingleInstanceLock":
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()

    def acquire(self) -> None:
        self.lock_file.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.lock_file, "a+b")
        try:
            self._fh.seek(0)
            self._fh.write(b"0")
            self._fh.flush()
            self._fh.seek(0)

            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self._fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

            self._fh.seek(0)
            self._fh.truncate()
            self._fh.write(f"pid={os.getpid()}\n".encode("utf-8"))
            self._fh.flush()
        except OSError as exc:
            self._fh.close()
            self._fh = None
            raise RuntimeError(
                f"已有另一个 core_indexer 正在运行，或 writer 锁被占用: {self.lock_file}"
            ) from exc

    def release(self) -> None:
        if self._fh is None:
            return

        try:
            self._fh.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self._fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
        finally:
            self._fh.close()
            self._fh = None


class IndexEventHandler(FileSystemEventHandler):
    """把 watchdog 事件转成最小化的索引任务。"""

    def __init__(self, task_queue: Queue, config: Config) -> None:
        self._task_queue = task_queue
        self._config = config

    def on_created(self, event) -> None:
        if not event.is_directory:
            self._queue_file(event.src_path)

    def on_modified(self, event) -> None:
        if not event.is_directory:
            self._queue_file(event.src_path)

    def on_deleted(self, event) -> None:
        path = Path(event.src_path)
        looks_like_dir = event.is_directory or path.suffix.lower() not in SUPPORTED_SUFFIXES
        self._enqueue(path, is_dir=looks_like_dir)

    def on_moved(self, event) -> None:
        if event.is_directory:
            self._enqueue(Path(event.src_path), is_dir=True)
            self._queue_file(event.dest_path)
        else:
            self._queue_file(event.src_path)
            self._queue_file(event.dest_path)

    def _queue_file(self, raw_path: str | bytes) -> None:
        path = Path(raw_path)
        if path.suffix.lower() not in SUPPORTED_SUFFIXES:
            return
        if path.name.startswith("~$"):
            return
        self._enqueue(path, is_dir=False)

    def _enqueue(self, path: Path, is_dir: bool) -> None:
        normalized = normalize_path(path)
        if not self._should_handle(path, normalized):
            return
        self._task_queue.put(IndexTask(path=path, is_dir=is_dir))

    def _should_handle(self, path: Path, normalized: str) -> bool:
        watch_root = normalize_path(self._config.watch_dir)
        if normalized != watch_root and not normalized.startswith(watch_root.rstrip("/") + "/"):
            return False

        index_root = normalize_path(self._config.index_dir)
        if normalized == index_root or normalized.startswith(index_root.rstrip("/") + "/"):
            return False

        parts = {part.lower() for part in path.parts}
        return not (parts & IGNORED_DIR_NAMES)


def normalize_path(path: Path) -> str:
    """统一 Windows 路径分隔符并转小写，作为 Tantivy 精确删除的 key。"""
    return str(path.resolve(strict=False)).replace("\\", "/").lower()


def setup_logging(log_file: Path) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    LOGGER.setLevel(logging.INFO)
    LOGGER.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    LOGGER.addHandler(stream_handler)

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    LOGGER.addHandler(file_handler)


def build_analyzer():
    return (
        tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.ngram(1, 2))
        .filter(tantivy.Filter.lowercase())
        .build()
    )


def resolve_content_tokenizer() -> str:
    """先用内存索引探测 ngram tokenizer 是否可用，不可用时回退 default。"""
    try:
        probe_schema = tantivy.SchemaBuilder().add_text_field("probe").build()
        probe_index = tantivy.Index(schema=probe_schema, path=None)
        probe_index.register_tokenizer(CUSTOM_TOKENIZER, build_analyzer())
        return CUSTOM_TOKENIZER
    except Exception as exc:
        LOGGER.warning("自定义中文分词器不可用，改用 default: %s", exc)
        return "default"


def build_schema(tokenizer_name: str):
    return (
        tantivy.SchemaBuilder()
        .add_text_field(PATH_FIELD, stored=True, fast=True, tokenizer_name="raw")
        .add_text_field(DISPLAY_PATH_FIELD, stored=True, tokenizer_name="raw")
        .add_text_field(FILENAME_FIELD, stored=True, tokenizer_name="raw")
        .add_text_field(FILETYPE_FIELD, stored=True, tokenizer_name="raw")
        .add_text_field(CONTENT_FIELD, stored=True, tokenizer_name=tokenizer_name)
        .add_integer_field(MTIME_FIELD, stored=True, indexed=True)
        .add_integer_field(SIZE_FIELD, stored=True, indexed=True)
        .build()
    )


def open_index(index_dir: Path):
    index_dir.mkdir(parents=True, exist_ok=True)
    tokenizer_name = resolve_content_tokenizer()
    index = tantivy.Index(schema=build_schema(tokenizer_name), path=str(index_dir))

    if tokenizer_name == CUSTOM_TOKENIZER:
        index.register_tokenizer(CUSTOM_TOKENIZER, build_analyzer())

    return index


def read_text_file(path: Path) -> str:
    data = path.read_bytes()
    for encoding in TEXT_ENCODINGS:
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            continue
    return data.decode("utf-8", errors="replace")


def read_docx_file(path: Path) -> str:
    document = DocxDocument(str(path))
    parts = [paragraph.text for paragraph in document.paragraphs if paragraph.text.strip()]

    for table in document.tables:
        for row in table.rows:
            cells = [cell.text.strip() for cell in row.cells]
            if any(cells):
                parts.append("\t".join(cells))

    return "\n".join(parts)


def extract_text(path: Path, config: Config) -> str | None:
    try:
        stat = path.stat()
    except OSError as exc:
        LOGGER.warning("无法读取文件状态，跳过: %s (%s)", path, exc)
        return None

    if stat.st_size > config.max_file_bytes:
        LOGGER.warning("文件超过 %s MB，跳过: %s", config.max_file_bytes // (1024 * 1024), path)
        return None

    suffix = path.suffix.lower()
    if suffix == ".docx":
        text = read_docx_file(path)
    elif suffix in {".txt", ".sql"}:
        text = read_text_file(path)
    else:
        return None

    if len(text) > config.max_content_chars:
        LOGGER.warning("文件内容过长，已截断索引: %s", path)
        text = text[: config.max_content_chars]

    return text


def delete_by_term(writer, field_name: str, value: str) -> int:
    if hasattr(writer, "delete_documents_by_term"):
        return writer.delete_documents_by_term(field_name, value)
    return writer.delete_documents(field_name, value)


def delete_exact_path(writer, path: Path) -> int:
    key = normalize_path(path)
    return delete_by_term(writer, PATH_FIELD, key)


def delete_path_prefix(index, writer, directory: Path) -> int:
    prefix = normalize_path(directory).rstrip("/") + "/"
    try:
        index.reload()
        searcher = index.searcher()
        terms = searcher.terms_with_prefix(PATH_FIELD, prefix, limit=10000)
    except Exception as exc:
        LOGGER.warning("无法按目录前缀删除索引，退回精确删除目录本身: %s (%s)", directory, exc)
        return delete_exact_path(writer, directory)

    deleted = 0
    for term, _ in terms:
        deleted += delete_by_term(writer, PATH_FIELD, str(term))
    return deleted


def upsert_file(writer, path: Path, config: Config) -> bool:
    text = extract_text(path, config)
    if text is None:
        deleted = delete_exact_path(writer, path)
        if deleted:
            LOGGER.info("移除索引: %s", path)
        return True

    stat = path.stat()
    key = normalize_path(path)

    document = tantivy.Document()
    document.add_text(PATH_FIELD, key)
    document.add_text(DISPLAY_PATH_FIELD, str(path))
    document.add_text(FILENAME_FIELD, path.name)
    document.add_text(FILETYPE_FIELD, path.suffix.lower().lstrip("."))
    document.add_text(CONTENT_FIELD, text)
    document.add_integer(MTIME_FIELD, stat.st_mtime_ns)
    document.add_integer(SIZE_FIELD, stat.st_size)

    delete_exact_path(writer, path)
    writer.add_document(document)
    LOGGER.info("索引更新: %s", path)
    return True


def process_task(index, writer, task: IndexTask, config: Config) -> bool:
    if task.is_dir:
        deleted = delete_path_prefix(index, writer, task.path)
        if deleted:
            LOGGER.info("目录删除，移除 %s 条索引: %s", deleted, task.path)
        return True

    if task.path.exists() and task.path.is_file():
        return upsert_file(writer, task.path, config)

    deleted = delete_exact_path(writer, task.path)
    if deleted:
        LOGGER.info("文件删除，移除索引: %s", task.path)
    return True


def drain_events(task_queue: Queue, pending: dict, debounce_seconds: float) -> None:
    while True:
        try:
            task = task_queue.get_nowait()
        except Empty:
            return

        key = (normalize_path(task.path), task.is_dir)
        pending[key] = (time.monotonic() + debounce_seconds, task)


def process_due_tasks(index, writer, pending: dict, config: Config) -> bool:
    now = time.monotonic()
    due = [(key, entry) for key, entry in pending.items() if entry[0] <= now]
    if not due:
        return False

    due.sort(key=lambda item: (not item[1][1].is_dir, item[0]))

    for key, (_, task) in due:
        pending.pop(key, None)
        try:
            process_task(index, writer, task, config)
        except Exception as exc:
            LOGGER.exception("处理索引任务失败: %s (%s)", task.path, exc)
            if task.attempts < MAX_RETRIES:
                retry = replace(task, attempts=task.attempts + 1)
                pending[key] = (time.monotonic() + 2.0, retry)

    return True


def run_service(config: Config) -> None:
    if not config.watch_dir.is_dir():
        raise RuntimeError(f"监听目录不存在或不是目录: {config.watch_dir}")

    with SingleInstanceLock(config.lock_file):
        index = open_index(config.index_dir)
        writer = index.writer(heap_size=50_000_000, num_threads=1)

        task_queue: Queue = Queue()
        event_handler = IndexEventHandler(task_queue, config)
        observer = Observer()
        observer.schedule(event_handler, str(config.watch_dir), recursive=True)

        stop_event = threading.Event()

        def request_stop(signum, frame) -> None:
            stop_event.set()

        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)

        pending: dict = {}
        observer.start()

        LOGGER.info("后台索引服务已启动")
        LOGGER.info("监听目录: %s", config.watch_dir)
        LOGGER.info("索引目录: %s", config.index_dir)
        LOGGER.info("支持格式: %s", ", ".join(sorted(SUPPORTED_SUFFIXES)))
        LOGGER.info("防抖: %s ms", int(config.debounce_seconds * 1000))
        LOGGER.info("未执行启动全量扫描；老文件只有保存一次后才会进入索引")

        try:
            while not stop_event.is_set():
                drain_events(task_queue, pending, config.debounce_seconds)
                if process_due_tasks(index, writer, pending, config):
                    writer.commit()
                    index.reload()
                else:
                    stop_event.wait(0.5)
        finally:
            observer.stop()
            observer.join(timeout=5)
            writer.commit()
            LOGGER.info("后台索引服务已停止")


def parse_args(argv: list[str] | None = None) -> Config:
    parser = argparse.ArgumentParser(description="watchdog + tantivy-py 本地文件索引后台服务")
    parser.add_argument("--watch-dir", type=Path, default=Path.cwd(), help="要监听的目录，默认当前目录")
    parser.add_argument(
        "--index-dir",
        type=Path,
        default=Path.cwd() / ".search_index",
        help="Tantivy 索引目录，默认当前目录下的 .search_index",
    )
    parser.add_argument("--debounce-ms", type=int, default=800, help="文件事件防抖毫秒数，默认 800")
    parser.add_argument("--max-file-mb", type=int, default=10, help="单个文件最大索引大小，默认 10MB")
    parser.add_argument("--max-content-chars", type=int, default=1_000_000, help="单个文件最大索引字符数")
    parser.add_argument("--lock-file", type=Path, default=None, help="writer 单实例锁文件")
    parser.add_argument("--log-file", type=Path, default=None, help="日志文件")

    args = parser.parse_args(argv)
    watch_dir = args.watch_dir.resolve(strict=False)
    index_dir = args.index_dir.resolve(strict=False)

    return Config(
        watch_dir=watch_dir,
        index_dir=index_dir,
        lock_file=(args.lock_file or index_dir / "writer.lock").resolve(strict=False),
        log_file=(args.log_file or index_dir / "core_indexer.log").resolve(strict=False),
        debounce_seconds=max(args.debounce_ms, 100) / 1000.0,
        max_file_bytes=max(args.max_file_mb, 1) * 1024 * 1024,
        max_content_chars=max(args.max_content_chars, 1000),
    )


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    setup_logging(config.log_file)

    try:
        run_service(config)
    except Exception as exc:
        LOGGER.exception("服务启动失败: %s", exc)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
