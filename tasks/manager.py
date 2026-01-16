"""
Менеджер задач для распределенной системы (только listing).
Обеспечивает эксклюзивный доступ к задачам через SELECT FOR UPDATE SKIP LOCKED.
"""
from typing import Optional, Tuple

from ..database.connection import Database
from ..database import queries as db_queries
from ..config import config
from ..utils.logging import get_logger

logger = get_logger(__name__)


class TaskManager:
    """
    Менеджер задач для воркера.
    Работает только с listing_tasks (без каталога).
    """

    def __init__(self, worker_id: str, server_id: str = None):
        """
        Args:
            worker_id: Уникальный ID воркера
            server_id: ID сервера (по умолчанию из конфига)
        """
        self.worker_id = worker_id
        self.server_id = server_id or config.server_id
        self._current_task: Optional[dict] = None

    async def get_next_task(self) -> Tuple[Optional[str], Optional[dict]]:
        """Получить следующую задачу (только listing)."""
        task = await self.acquire_listing_task()
        if task:
            return ("listing", task)
        return (None, None)

    async def acquire_listing_task(self) -> Optional[dict]:
        """
        Взять задачу парсинга объявления.
        Использует SELECT FOR UPDATE SKIP LOCKED для атомарного захвата.

        Returns:
            dict с данными задачи или None
        """
        async with Database.transaction() as conn:
            row = await conn.fetchrow(db_queries.LISTING_ACQUIRE)
            if not row:
                return None

            await conn.execute(
                db_queries.LISTING_MARK_IN_PROGRESS,
                self.worker_id,
                self.server_id,
                row["id"],
            )

            task = dict(row)
            self._current_task = task

            logger.info(
                f"[{self.worker_id}] Взята задача объявления: item_id={task['item_id']}"
            )

            return task

    async def complete_listing_task(self, task_id: int, result: str = None):
        """
        Отметить задачу объявления как завершённую.

        Args:
            task_id: ID задачи
            result: Результат обработки ('completed', 'not_found', 'failed')
        """
        await Database.execute(db_queries.LISTING_COMPLETE, task_id, result)

        self._current_task = None
        logger.info(
            f"[{self.worker_id}] Задача объявления {task_id} завершена (result={result})"
        )

    async def return_current_task(self):
        """
        Вернуть текущую задачу в очередь (при ошибке/shutdown).
        Увеличивает retry_count, после 3 попыток ставит failed.
        """
        if not self._current_task:
            return

        task_id = self._current_task["id"]
        current_retry = self._current_task.get("retry_count") or 0

        await Database.execute(db_queries.LISTING_RETURN, task_id)

        new_retry = current_retry + 1
        if new_retry >= 3:
            logger.warning(
                f"[{self.worker_id}] Задача объявления {task_id} помечена как failed (retry={new_retry})"
            )
        else:
            logger.info(
                f"[{self.worker_id}] Задача объявления {task_id} возвращена в очередь (retry={new_retry})"
            )

        self._current_task = None

    @staticmethod
    async def cleanup_stale_tasks() -> dict:
        """
        Вернуть зависшие задачи в очередь.

        Зависшими считаются задачи in_progress старше 5 минут.

        Returns:
            dict: {'listings': int}
        """
        result = await Database.execute(db_queries.LISTING_CLEANUP_STALE)
        try:
            listings_count = int(result.split()[-1]) if result else 0
        except (ValueError, IndexError):
            listings_count = 0

        if listings_count > 0:
            logger.info(f"Очищено зависших задач: listings={listings_count}")

        return {"listings": listings_count}
