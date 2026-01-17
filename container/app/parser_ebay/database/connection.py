"""
Асинхронное подключение к PostgreSQL через asyncpg.
Использует пул соединений для эффективной работы с множеством воркеров.
"""
import asyncio
from typing import Optional, Any, List
from contextlib import asynccontextmanager

import asyncpg

from ..config import config
from ..utils.logging import get_logger

logger = get_logger(__name__)


class Database:
    """
    Менеджер подключений к PostgreSQL.
    Singleton с ленивой инициализацией пула.
    """

    _pool: Optional[asyncpg.Pool] = None
    _lock: asyncio.Lock = asyncio.Lock()

    @classmethod
    async def get_pool(cls) -> asyncpg.Pool:
        """
        Получить пул соединений (ленивая инициализация).
        Потокобезопасно через asyncio.Lock.

        Returns:
            asyncpg.Pool
        """
        if cls._pool is None:
            async with cls._lock:
                if cls._pool is None:
                    cls._pool = await cls._create_pool()
        return cls._pool

    @classmethod
    async def _create_pool(cls) -> asyncpg.Pool:
        """Создать новый пул соединений."""
        logger.info("Создание пула соединений к БД...")

        pool = await asyncpg.create_pool(
            dsn=config.database_url,
            min_size=config.db_min_pool_size,
            max_size=config.db_max_pool_size,
            command_timeout=config.db_command_timeout,
            # Автоматический retry при потере соединения
            max_inactive_connection_lifetime=300.0,
        )

        logger.info(
            f"Пул соединений создан: min={config.db_min_pool_size}, max={config.db_max_pool_size}"
        )
        return pool

    @classmethod
    @asynccontextmanager
    async def acquire(cls):
        """
        Контекстный менеджер для получения соединения из пула.

        Использование:
            async with Database.acquire() as conn:
                await conn.execute("SELECT 1")

        Yields:
            asyncpg.Connection
        """
        pool = await cls.get_pool()
        async with pool.acquire() as connection:
            yield connection

    @classmethod
    @asynccontextmanager
    async def transaction(cls):
        """
        Контекстный менеджер для транзакции.
        Автоматический rollback при исключении.

        Использование:
            async with Database.transaction() as conn:
                await conn.execute("INSERT ...")
                await conn.execute("UPDATE ...")

        Yields:
            asyncpg.Connection
        """
        async with cls.acquire() as connection:
            async with connection.transaction():
                yield connection

    @classmethod
    async def execute(cls, query: str, *args, timeout: float = None) -> str:
        """
        Выполнить SQL команду.

        Args:
            query: SQL запрос
            *args: Параметры запроса
            timeout: Таймаут выполнения

        Returns:
            Результат выполнения (строка статуса)
        """
        pool = await cls.get_pool()
        return await pool.execute(query, *args, timeout=timeout)

    @classmethod
    async def fetch(cls, query: str, *args, timeout: float = None) -> List[asyncpg.Record]:
        """
        Выполнить SELECT и вернуть все строки.

        Args:
            query: SQL запрос
            *args: Параметры запроса
            timeout: Таймаут выполнения

        Returns:
            Список записей
        """
        pool = await cls.get_pool()
        return await pool.fetch(query, *args, timeout=timeout)

    @classmethod
    async def fetchrow(cls, query: str, *args, timeout: float = None) -> Optional[asyncpg.Record]:
        """
        Выполнить SELECT и вернуть одну строку.

        Args:
            query: SQL запрос
            *args: Параметры запроса
            timeout: Таймаут выполнения

        Returns:
            Запись или None
        """
        pool = await cls.get_pool()
        return await pool.fetchrow(query, *args, timeout=timeout)

    @classmethod
    async def fetchval(cls, query: str, *args, timeout: float = None) -> Any:
        """
        Выполнить SELECT и вернуть одно значение.

        Args:
            query: SQL запрос
            *args: Параметры запроса
            timeout: Таймаут выполнения

        Returns:
            Значение первой колонки первой строки
        """
        pool = await cls.get_pool()
        return await pool.fetchval(query, *args, timeout=timeout)

    @classmethod
    async def close(cls):
        """Закрыть пул соединений."""
        if cls._pool is not None:
            logger.info("Закрытие пула соединений...")
            try:
                # Таймаут 5 секунд для закрытия
                await asyncio.wait_for(cls._pool.close(), timeout=5.0)
            except asyncio.TimeoutError:
                logger.warning("Таймаут при закрытии пула, принудительное завершение")
                cls._pool.terminate()
            cls._pool = None
            logger.info("Пул соединений закрыт")

    @classmethod
    async def is_connected(cls) -> bool:
        """
        Проверить подключение к БД.

        Returns:
            True если подключение работает
        """
        try:
            result = await cls.fetchval("SELECT 1")
            return result == 1
        except Exception:
            return False
