"""
Главная точка входа photo_eb.
Запускает воркеров для парсинга листингов по item_id.
"""
import asyncio
import logging
import signal
from typing import List, Optional

from .config import config
from .database.connection import Database
from .proxy.manager import ProxyManager
from .tasks.manager import TaskManager
from .browser.manager import BrowserManager
from .browser.cloudflare import CloudflareHandler, CloudflareError, PageLoadError
from .utils.logging import (
    setup_logging,
    start_db_logging,
    stop_db_logging,
    get_logger,
    set_worker_context,
    set_batch_context,
    set_task_context,
    clear_task_context,
    log_event,
)
from . import database as database_module

logger = get_logger(__name__)


class Application:
    """Главный класс приложения."""

    def __init__(self):
        self.shutdown_event = asyncio.Event()
        self.workers: List[asyncio.Task] = []
        self.active_workers_count = 0
        self.cleanup_task: Optional[asyncio.Task] = None

    async def startup(self):
        """Инициализация приложения."""
        logger.info(f"Запуск photo_eb на сервере {config.server_id}")
        logger.info(f"Воркеров: {config.workers_count}")

        if not await Database.is_connected():
            raise RuntimeError("Не удалось подключиться к базе данных")

        await start_db_logging(database_module)

        # Очистка зависших прокси и задач
        await ProxyManager.cleanup_stale_locks(config.server_id)
        await TaskManager.cleanup_stale_tasks()

        proxy_stats = await ProxyManager.get_stats()
        logger.info(
            f"Прокси: всего={proxy_stats['total']}, "
            f"доступно={proxy_stats['available']}, "
            f"активно={proxy_stats['active']}, "
            f"заморожено={proxy_stats['frozen']}"
        )

        logger.info("Инициализация завершена")

    async def shutdown(self):
        """Graceful shutdown."""
        logger.info(f"Начало shutdown, таймаут: {config.shutdown_timeout}с")
        self.shutdown_event.set()

        if self.cleanup_task:
            self.cleanup_task.cancel()
            try:
                await self.cleanup_task
            except asyncio.CancelledError:
                pass
            logger.info("Периодический cleanup остановлен")

        if self.workers:
            logger.info(f"Ожидание завершения {len(self.workers)} воркеров...")
            done, pending = await asyncio.wait(
                self.workers,
                timeout=config.shutdown_timeout
            )
            for task in pending:
                task.cancel()
            if pending:
                try:
                    await asyncio.wait(pending, timeout=10)
                except Exception as e:
                    logger.warning(f"Ошибка ожидания отмены: {e}")
            logger.info(f"Завершено: {len(done)}, отменено: {len(pending)}")

        await stop_db_logging()
        await Database.close()

        logger.info("Shutdown завершен")

    def handle_signal(self, signame: str):
        """Обработчик сигналов ОС."""
        logger.info(f"Получен сигнал {signame}")
        self.shutdown_event.set()

    async def _periodic_cleanup(self):
        """Фоновая задача периодической очистки зависших задач."""
        logger.info("Запущен периодический cleanup зависших задач (интервал: 30 сек)")

        while not self.shutdown_event.is_set():
            try:
                try:
                    await asyncio.wait_for(
                        self.shutdown_event.wait(),
                        timeout=30.0
                    )
                    break
                except asyncio.TimeoutError:
                    pass

                await TaskManager.cleanup_stale_tasks()
            except asyncio.CancelledError:
                logger.info("Периодический cleanup отменён")
                raise
            except Exception as e:
                logger.error(f"Ошибка в периодическом cleanup: {e}")
                await asyncio.sleep(5)

    async def run(self):
        """Главный цикл приложения."""
        loop = asyncio.get_event_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(
                sig,
                lambda s=sig: self.handle_signal(s.name)
            )

        try:
            await self.startup()

            logger.info(f"Запуск {config.workers_count} воркеров...")
            self.workers = [
                asyncio.create_task(self._run_worker_loop(i))
                for i in range(config.workers_count)
            ]

            self.cleanup_task = asyncio.create_task(self._periodic_cleanup())

            logger.info("Приложение запущено. Ожидание сигнала остановки...")
            await self.shutdown_event.wait()
        finally:
            await self.shutdown()

    async def _run_worker_loop(self, worker_num: int):
        """
        Обёртка для бесконечного перезапуска воркера.
        При ошибке воркер перезапускается автоматически.
        """
        worker_id = f"{config.server_id}-worker-{worker_num}"

        while not self.shutdown_event.is_set():
            try:
                await self._run_worker(worker_num)
            except asyncio.CancelledError:
                logger.info(f"[{worker_id}] Получен сигнал отмены")
                raise
            except Exception as e:
                logger.error(f"[{worker_id}] Воркер упал: {e}", exc_info=True)
                await asyncio.sleep(1)

    async def _run_worker(self, worker_num: int):
        """
        Основной цикл воркера.
        Берёт задачи из очереди и выполняет парсинг.
        """
        worker_id = f"{config.server_id}-worker-{worker_num}"
        set_worker_context(worker_id, config.server_id)
        set_batch_context(config.batch_id)

        logger.info(f"[{worker_id}] Воркер запущен")
        self.active_workers_count += 1

        proxy_manager = ProxyManager(worker_id, config.server_id)
        task_manager = TaskManager(worker_id, config.server_id)
        browser_manager = BrowserManager(worker_id)
        cf_handler = CloudflareHandler(worker_id)

        try:
            while not self.shutdown_event.is_set():
                try:
                    if not proxy_manager.has_proxy:
                        proxy = await proxy_manager.acquire_proxy()
                        if not proxy:
                            logger.debug(f"[{worker_id}] Нет доступных прокси, ждём...")
                            await asyncio.sleep(5)
                            continue
                        await browser_manager.create(proxy)

                    task_type, task = await task_manager.get_next_task()
                    if not task:
                        await asyncio.sleep(2)
                        continue

                    if task_type == "listing":
                        await self._process_listing(
                            task, browser_manager, task_manager,
                            proxy_manager, cf_handler
                        )

                except asyncio.CancelledError:
                    await task_manager.return_current_task()
                    raise

                except CloudflareError as e:
                    logger.warning(f"[{worker_id}] CloudflareError: {e}")
                    await task_manager.return_current_task()
                    await browser_manager.close()

                except PageLoadError as e:
                    logger.warning(f"[{worker_id}] PageLoadError: {e}")
                    await task_manager.return_current_task()
                    await browser_manager.close()
                    await proxy_manager.release_proxy()

                except Exception as e:
                    error_msg = str(e).lower()
                    browser_errors = [
                        "browser has been closed",
                        "target page",
                        "context has been closed",
                        "connection closed",
                        "target closed",
                        "session closed",
                    ]

                    await task_manager.return_current_task()

                    if any(err in error_msg for err in browser_errors):
                        logger.warning(
                            f"[{worker_id}] Браузер упал, пересоздаём (НЕ замораживаем прокси): {e}"
                        )
                        await browser_manager.close()
                        await proxy_manager.release_proxy()
                    else:
                        logger.error(f"[{worker_id}] Ошибка в цикле: {e}")
                        await proxy_manager.freeze_proxy(str(e))
                        await browser_manager.close()

        finally:
            self.active_workers_count -= 1
            await browser_manager.close()
            await proxy_manager.release_proxy()
            logger.info(f"[{worker_id}] Воркер остановлен")

    async def _process_listing(
        self,
        task: dict,
        browser_manager: BrowserManager,
        task_manager: TaskManager,
        proxy_manager: ProxyManager,
        cf_handler: CloudflareHandler
    ):
        """
        Минимальная обработка листинга.
        Загружает страницу и фиксирует статус без парсинга данных.
        """
        item_id = task["item_id"]

        set_task_context(item_id=item_id, component="listing")
        log_event(logger, logging.INFO, "listing_start", f"Парсинг объявления: {item_id}")

        url = f"https://www.ebay.com/itm/{item_id}"
        _, nav_timings = await cf_handler.handle_navigation(
            browser_manager.page,
            url,
            proxy_manager
        )

        is_error = await cf_handler.is_error_page(browser_manager.page)
        result = "not_found" if is_error else "completed"

        await task_manager.complete_listing_task(task["id"], result=result)

        log_event(
            logger,
            logging.INFO,
            "listing_done",
            f"Завершено: {item_id}",
            result=result,
            nav_timings=nav_timings,
        )

        clear_task_context()


def main():
    """Entry point."""
    setup_logging()
    app = Application()
    asyncio.run(app.run())


if __name__ == "__main__":
    main()
