"""
Менеджер прокси для распределенной системы.
Обеспечивает эксклюзивный доступ к прокси через SELECT FOR UPDATE SKIP LOCKED.
"""
import asyncio
from datetime import datetime, timedelta
from typing import Optional
from dataclasses import dataclass

import logging

from ..database.connection import Database
from ..database import queries as db_queries
from ..config import config
from ..utils.logging import get_logger, log_event, set_task_context

logger = get_logger(__name__)


@dataclass
class ProxyInfo:
    """Информация о прокси."""

    id: int
    proxy_string: str  # ip:port:user:password
    cloudflare_fail_count: int

    @property
    def _parts(self) -> list:
        """Парсинг строки прокси с учетом возможного двоеточия в пароле."""
        return self.proxy_string.split(":", 3)

    @property
    def host(self) -> str:
        """IP адрес прокси."""
        return self._parts[0]

    @property
    def port(self) -> int:
        """Порт прокси."""
        return int(self._parts[1])

    @property
    def username(self) -> Optional[str]:
        """Имя пользователя (если есть)."""
        parts = self._parts
        return parts[2] if len(parts) > 2 else None

    @property
    def password(self) -> Optional[str]:
        """Пароль (если есть)."""
        parts = self._parts
        return parts[3] if len(parts) > 3 else None

    def to_playwright_format(self) -> dict:
        """
        Конвертация в формат для Playwright/Camoufox.

        Returns:
            dict с ключами server, username, password
        """
        proxy_dict = {"server": f"http://{self.host}:{self.port}"}
        if self.username:
            proxy_dict["username"] = self.username
        if self.password:
            proxy_dict["password"] = self.password
        return proxy_dict

    def __repr__(self) -> str:
        return f"ProxyInfo(id={self.id}, host={self.host}:{self.port}, cf_fails={self.cloudflare_fail_count})"


class ProxyManager:
    """
    Менеджер прокси для воркера.
    Обеспечивает thread-safe операции с прокси.
    """

    def __init__(self, worker_id: str, server_id: str = None):
        """
        Args:
            worker_id: Уникальный ID воркера
            server_id: ID сервера (по умолчанию из конфига)
        """
        self.worker_id = worker_id
        self.server_id = server_id or config.server_id
        self._current_proxy: Optional[ProxyInfo] = None
        self._lock = asyncio.Lock()

    @property
    def current_proxy(self) -> Optional[ProxyInfo]:
        """Текущий прокси воркера."""
        return self._current_proxy

    @property
    def has_proxy(self) -> bool:
        """Есть ли активный прокси."""
        return self._current_proxy is not None

    async def acquire_proxy(self) -> Optional[ProxyInfo]:
        """
        Получить свободный прокси с эксклюзивной блокировкой.

        Использует SELECT FOR UPDATE SKIP LOCKED для атомарного захвата.
        Пропускает замороженные и уже занятые прокси.

        Returns:
            ProxyInfo если прокси найден, None если все заняты/заморожены
        """
        async with self._lock:
            # Сначала освобождаем текущий прокси если есть
            if self._current_proxy:
                await self._release_proxy_internal()

            async with Database.transaction() as conn:
                # Атомарный захват прокси
                # SKIP LOCKED пропускает уже заблокированные строки другими транзакциями
                row = await conn.fetchrow(db_queries.PROXY_SELECT_AVAILABLE)

                if not row:
                    logger.warning(f"[{self.worker_id}] Нет доступных прокси")
                    return None

                # Помечаем как занятый
                await conn.execute(
                    db_queries.PROXY_MARK_ACTIVE,
                    self.worker_id,
                    self.server_id,
                    row["id"],
                )

                self._current_proxy = ProxyInfo(
                    id=row["id"],
                    proxy_string=row["proxy_string"],
                    cloudflare_fail_count=row["cloudflare_fail_count"],
                )

                set_task_context(component="proxy")
                log_event(logger, logging.INFO, "proxy_acquired",
                          f"Прокси захвачен: {self._current_proxy.host}:{self._current_proxy.port}",
                          proxy_host=self._current_proxy.host,
                          proxy_port=self._current_proxy.port,
                          cf_fail_count=self._current_proxy.cloudflare_fail_count)

                return self._current_proxy

    async def _release_proxy_internal(self):
        """Внутренний метод освобождения прокси (без блокировки)."""
        if not self._current_proxy:
            return

        proxy_host = self._current_proxy.host

        await Database.execute(db_queries.PROXY_RELEASE, self._current_proxy.id)

        set_task_context(component="proxy")
        log_event(logger, logging.INFO, "proxy_released",
                  f"Прокси освобожден: {proxy_host}",
                  proxy_host=proxy_host)
        self._current_proxy = None

    async def _freeze_proxy_internal(self, reason: str = None):
        """Внутренний метод заморозки прокси (без блокировки)."""
        if not self._current_proxy:
            return

        freeze_until = datetime.utcnow() + timedelta(hours=config.proxy_freeze_hours)
        proxy_host = self._current_proxy.host

        await Database.execute(
            db_queries.PROXY_FREEZE,
            freeze_until,
            self._current_proxy.id,
        )

        set_task_context(component="proxy")
        log_event(logger, logging.WARNING, "proxy_frozen",
                  f"Прокси заморожен: {proxy_host}",
                  proxy_host=proxy_host,
                  reason=reason,
                  frozen_until=freeze_until.isoformat(),
                  freeze_hours=config.proxy_freeze_hours)
        self._current_proxy = None

    async def release_proxy(self):
        """
        Освободить текущий прокси.
        Вызывается при завершении работы или смене прокси.
        """
        async with self._lock:
            await self._release_proxy_internal()

    async def freeze_proxy(self, reason: str = None):
        """
        Заморозить текущий прокси на 24 часа.
        Используется при критических ошибках (неработающий прокси, бан).

        Args:
            reason: Причина заморозки (для логов)
        """
        async with self._lock:
            await self._freeze_proxy_internal(reason)

    async def increment_cloudflare_fail(self) -> bool:
        """
        Увеличить счетчик неудач Cloudflare.

        Returns:
            True если достигнут лимит и прокси заморожен
        """
        async with self._lock:
            if not self._current_proxy:
                return False

            # Инкремент счетчика
            new_count = await Database.fetchval(
                db_queries.PROXY_INCREMENT_CF_FAIL,
                self._current_proxy.id,
            )

            self._current_proxy.cloudflare_fail_count = new_count

            logger.debug(
                f"[{self.worker_id}] CF fail count: {new_count}/{config.cloudflare_max_retries}"
            )

            # Проверяем лимит
            if new_count >= config.cloudflare_max_retries:
                await self._freeze_proxy_internal(reason=f"Cloudflare failures: {new_count}")
                return True

            return False

    async def reset_cloudflare_fails(self):
        """Сбросить счетчик неудач Cloudflare (при успешном прохождении)."""
        async with self._lock:
            if not self._current_proxy:
                return

            if self._current_proxy.cloudflare_fail_count > 0:
                await Database.execute(
                    db_queries.PROXY_RESET_CF_FAIL,
                    self._current_proxy.id,
                )
                self._current_proxy.cloudflare_fail_count = 0
                logger.debug(f"[{self.worker_id}] CF fail count сброшен")

    @staticmethod
    async def get_stats() -> dict:
        """
        Получить статистику по прокси.

        Returns:
            dict с ключами total, active, frozen, available
        """
        stats = await Database.fetchrow(db_queries.PROXY_STATS)
        return dict(stats) if stats else {"total": 0, "active": 0, "frozen": 0, "available": 0}

    @staticmethod
    async def cleanup_stale_locks(server_id: str = None):
        """
        Очистить зависшие блокировки прокси.
        Вызывается при старте для освобождения прокси от упавших воркеров.

        Args:
            server_id: ID сервера. Если указан, очищает ВСЕ прокси этого сервера.
                      Если не указан, очищает только старые прокси (>5 минут).
        """
        total_cleaned = 0

        # 1. Если указан server_id - освобождаем ВСЕ прокси этого сервера
        # Это критично при рестарте контейнера, когда старые worker_id больше не существуют
        if server_id:
            result = await Database.execute(
                db_queries.PROXY_CLEANUP_BY_SERVER,
                server_id
            )

            try:
                count = int(result.split()[-1]) if result else 0
            except (ValueError, IndexError):
                count = 0

            if count > 0:
                logger.info(f"Освобождено {count} прокси сервера {server_id}")
                total_cleaned += count

        # 2. Также освобождаем старые прокси (>5 минут) от любых серверов
        # Это страховка на случай, если какой-то сервер упал и не освободил прокси
        result = await Database.execute(db_queries.PROXY_CLEANUP_OLD)

        try:
            count = int(result.split()[-1]) if result else 0
        except (ValueError, IndexError):
            count = 0

        if count > 0:
            logger.info(f"Освобождено {count} старых (>5 мин) прокси")
            total_cleaned += count

        if total_cleaned > 0:
            logger.info(f"Всего освобождено {total_cleaned} зависших прокси")

    @staticmethod
    async def get_all_proxies() -> list:
        """
        Получить список всех прокси.

        Returns:
            Список записей прокси
        """
        return await Database.fetch(db_queries.PROXY_SELECT_ALL)
