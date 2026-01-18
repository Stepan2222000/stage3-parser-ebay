"""
Менеджер задач для распределенной системы (только listing).
Обеспечивает эксклюзивный доступ к задачам через SELECT FOR UPDATE SKIP LOCKED.
"""
from typing import Optional, Tuple, List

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

            logger.info(f"Получена задача: {task['item_id']}")

            return task

    async def complete_listing_task(
        self,
        task_id: int,
        result: str = None,
        conn=None,
        finalize: bool = True,
    ):
        """
        Отметить задачу объявления как завершённую.

        Args:
            task_id: ID задачи
            result: Результат обработки ('completed', 'no_images', 'not_found', 'item_deleted', 'failed')
            conn: Опционально активное соединение (для транзакции)
            finalize: Сбрасывать ли текущую задачу локально
        """
        if conn is not None:
            await conn.execute(db_queries.LISTING_COMPLETE, task_id, result)
        else:
            await Database.execute(db_queries.LISTING_COMPLETE, task_id, result)

        if finalize:
            self.finalize_listing_task(task_id, result)

    def finalize_listing_task(self, task_id: int, result: str = None):
        """
        Локально завершить задачу после успешного коммита (без запроса в БД).
        """
        self._current_task = None
        logger.info(f"Задача завершена: {task_id} (результат: {result})")

    async def return_current_task(self):
        """
        Вернуть текущую задачу в очередь (при ошибке/shutdown).
        Увеличивает retry_count, после 6 попыток ставит failed.
        """
        if not self._current_task:
            return

        task_id = self._current_task["id"]
        current_retry = self._current_task.get("retry_count") or 0

        await Database.execute(db_queries.LISTING_RETURN, task_id)

        new_retry = current_retry + 1
        if new_retry >= 6:
            logger.warning(f"Задача помечена как failed: {task_id} (попыток: {new_retry})")
        else:
            logger.info(f"Задача возвращена в очередь: {task_id} (попытка: {new_retry})")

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

    async def create_listing_tasks(self, item_ids: List[str]) -> List[str]:
        """
        Создать задачи по списку item_id, пропуская item_id с активными задачами
        (pending/in_progress) или уже сохраненными фото.

        Returns:
            Список item_id, для которых задачи были созданы.
        """
        if not item_ids:
            return []

        unique_ids = list(dict.fromkeys(item_ids))
        rows = await Database.fetch(db_queries.LISTING_INSERT, unique_ids)
        created = [row["item_id"] for row in rows] if rows else []

        logger.info(
            f"[{self.worker_id}] Созданы задачи: {len(created)}/{len(unique_ids)}"
        )
        return created
