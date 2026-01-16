"""
Система логирования с записью в БД и Loki.
Поддерживает структурированные JSON логи для Loki и текстовые для консоли.
"""
import logging
import asyncio
import json
import sys
from datetime import datetime, timezone
from typing import Optional, Dict, Any
from contextvars import ContextVar
from pathlib import Path

from ..database import queries as db_queries

# Контекстные переменные для идентификации воркера и задачи
current_worker_id: ContextVar[Optional[str]] = ContextVar("worker_id", default=None)
current_server_id: ContextVar[Optional[str]] = ContextVar("server_id", default=None)
current_article: ContextVar[Optional[str]] = ContextVar("article", default=None)
current_article_id: ContextVar[Optional[int]] = ContextVar("article_id", default=None)
current_item_id: ContextVar[Optional[str]] = ContextVar("item_id", default=None)
current_component: ContextVar[Optional[str]] = ContextVar("component", default=None)
current_batch_id: ContextVar[Optional[str]] = ContextVar("batch_id", default=None)

# Глобальный database handler
_db_handler: Optional["DatabaseLogHandler"] = None
_json_handler: Optional["JsonFileHandler"] = None

# Путь к JSON логам для Loki (из env или дефолт для Docker)
import os
_log_dir = os.environ.get("LOKI_LOG_DIR", "/app/logs")
LOKI_LOG_FILE = Path(_log_dir) / "loki.jsonl"


class JsonFileHandler(logging.Handler):
    """
    Handler для записи JSON логов в файл для Loki/Promtail.
    Каждая строка - отдельный JSON объект.
    """

    def __init__(self, filepath: Path):
        super().__init__()
        self.filepath = filepath
        self.filepath.parent.mkdir(parents=True, exist_ok=True)
        self._file = None

    def _ensure_file(self):
        if self._file is None:
            self._file = open(self.filepath, "a", encoding="utf-8", buffering=1)

    def emit(self, record: logging.LogRecord):
        try:
            self._ensure_file()

            # Базовая структура
            log_entry = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "level": record.levelname,
                "logger": record.name,
                "msg": record.getMessage(),
            }

            # Добавляем контекст
            if worker := current_worker_id.get():
                log_entry["worker"] = worker
            if server := current_server_id.get():
                log_entry["server"] = server
            if article := current_article.get():
                log_entry["article"] = article
            if article_id := current_article_id.get():
                log_entry["article_id"] = article_id
            if item_id := current_item_id.get():
                log_entry["item_id"] = item_id
            if component := current_component.get():
                log_entry["component"] = component
            if batch_id := current_batch_id.get():
                log_entry["batch_id"] = batch_id

            # Добавляем extra поля из record
            if hasattr(record, "event"):
                log_entry["event"] = record.event
            if hasattr(record, "extra_data"):
                log_entry.update(record.extra_data)

            self._file.write(json.dumps(log_entry, ensure_ascii=False) + "\n")
        except Exception as e:
            print(f"[JSON LOG ERROR] {e}", file=sys.stderr)

    def close(self):
        if self._file:
            self._file.close()
            self._file = None
        super().close()


class DatabaseLogHandler(logging.Handler):
    """
    Handler для записи логов в PostgreSQL.
    Использует asyncio очередь для неблокирующей записи.
    """

    def __init__(self):
        super().__init__()
        self._queue: Optional[asyncio.Queue] = None
        self._task: Optional[asyncio.Task] = None
        self._running = False

    async def start(self, database_module):
        """
        Запустить фоновую задачу записи логов.

        Args:
            database_module: Модуль database.connection с классом Database
        """
        if self._running:
            return
        self._database = database_module
        self._queue = asyncio.Queue(maxsize=10000)
        self._running = True
        self._task = asyncio.create_task(self._writer())

    async def stop(self):
        """Остановить и дождаться записи оставшихся логов."""
        self._running = False
        if self._task:
            # Даём время на запись оставшихся логов
            try:
                await asyncio.wait_for(self._queue.join(), timeout=5.0)
            except asyncio.TimeoutError:
                pass
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _writer(self):
        """Фоновая задача записи логов в БД."""
        while self._running or (self._queue and not self._queue.empty()):
            try:
                record = await asyncio.wait_for(self._queue.get(), timeout=1.0)

                try:
                    await self._database.Database.execute(
                        db_queries.ACTION_LOG_INSERT,
                        record["level"],
                        record["message"],
                        record["worker_id"],
                        record["server_id"],
                        json.dumps(record.get("extra")) if record.get("extra") else None,
                        record["created_at"],
                    )
                except Exception as e:
                    # Не падаем при ошибке записи лога
                    print(f"[LOG DB ERROR] {e}", file=sys.stderr)

                self._queue.task_done()
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[LOG WRITER ERROR] {e}", file=sys.stderr)

    def emit(self, record: logging.LogRecord):
        """Добавить лог в очередь."""
        if self._queue is None or not self._running:
            return

        log_entry = {
            "level": record.levelname,
            "message": self.format(record),
            "worker_id": current_worker_id.get(),
            "server_id": current_server_id.get(),
            "extra": getattr(record, "extra", None),
            "created_at": datetime.utcnow(),
        }

        try:
            self._queue.put_nowait(log_entry)
        except asyncio.QueueFull:
            pass  # Пропускаем если очередь переполнена


def setup_logging(level: int = logging.INFO):
    """
    Настроить систему логирования.

    Args:
        level: Уровень логирования (по умолчанию INFO)
    """
    global _db_handler, _json_handler

    # Формат текстовых логов для консоли
    text_formatter = logging.Formatter(
        "[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Console handler (текстовые логи)
    console_handler = logging.StreamHandler(sys.stderr)
    console_handler.setFormatter(text_formatter)
    console_handler.setLevel(level)

    # Database handler
    _db_handler = DatabaseLogHandler()
    _db_handler.setFormatter(text_formatter)
    _db_handler.setLevel(level)

    # JSON file handler для Loki
    _json_handler = JsonFileHandler(LOKI_LOG_FILE)
    _json_handler.setLevel(level)

    # Настройка root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    # Очищаем существующие handlers
    root_logger.handlers.clear()
    root_logger.addHandler(console_handler)
    root_logger.addHandler(_db_handler)
    root_logger.addHandler(_json_handler)

    # Уменьшить уровень для шумных библиотек
    logging.getLogger("asyncpg").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)


async def start_db_logging(database_module):
    """
    Запустить запись логов в БД.

    Args:
        database_module: Модуль database.connection
    """
    global _db_handler
    if _db_handler:
        await _db_handler.start(database_module)


async def stop_db_logging():
    """Остановить запись логов в БД."""
    global _db_handler, _json_handler
    if _db_handler:
        await _db_handler.stop()
    if _json_handler:
        _json_handler.close()


def get_logger(name: str) -> logging.Logger:
    """
    Получить логгер по имени.

    Args:
        name: Имя логгера (обычно __name__)

    Returns:
        logging.Logger
    """
    return logging.getLogger(name)


def set_worker_context(worker_id: str, server_id: str):
    """
    Установить контекст воркера для логов.

    Args:
        worker_id: ID воркера
        server_id: ID сервера
    """
    current_worker_id.set(worker_id)
    current_server_id.set(server_id)


def set_batch_context(batch_id: Optional[str]):
    """
    Установить контекст batch_id для логов.

    Args:
        batch_id: ID батча/запуска
    """
    current_batch_id.set(batch_id)


def clear_worker_context():
    """Очистить контекст воркера."""
    current_worker_id.set(None)
    current_server_id.set(None)
    current_batch_id.set(None)
    current_article.set(None)
    current_article_id.set(None)
    current_item_id.set(None)
    current_component.set(None)


def set_task_context(
    article: Optional[str] = None,
    article_id: Optional[int] = None,
    item_id: Optional[str] = None,
    component: Optional[str] = None,
):
    """
    Установить контекст текущей задачи.

    Args:
        article: Артикул (например "03F103464D")
        article_id: ID артикула в БД
        item_id: eBay item ID
        component: Компонент (catalog, listing, browser, proxy, cloudflare)
    """
    if article is not None:
        current_article.set(article)
    if article_id is not None:
        current_article_id.set(article_id)
    if item_id is not None:
        current_item_id.set(item_id)
    if component is not None:
        current_component.set(component)


def clear_task_context():
    """Очистить контекст задачи (но не воркера)."""
    current_article.set(None)
    current_article_id.set(None)
    current_item_id.set(None)
    current_component.set(None)


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    msg: str = "",
    **extra_data
):
    """
    Залогировать структурированное событие.

    Args:
        logger: Логгер
        level: Уровень (logging.INFO, logging.WARNING, etc)
        event: Тип события (catalog_start, listing_done, etc)
        msg: Опциональное текстовое сообщение
        **extra_data: Дополнительные данные для JSON

    Example:
        log_event(logger, logging.INFO, "listing_start",
                  item_id="123456", article="ABC123")
    """
    # Формируем текстовое сообщение для консоли
    text_msg = f"[{event}]"
    if msg:
        text_msg += f" {msg}"
    if extra_data:
        details = " | ".join(f"{k}={v}" for k, v in extra_data.items() if v is not None)
        if details:
            text_msg += f" | {details}"

    # Создаём record с дополнительными атрибутами
    record = logger.makeRecord(
        logger.name, level, "", 0, text_msg, (), None
    )
    record.event = event
    record.extra_data = extra_data

    logger.handle(record)
