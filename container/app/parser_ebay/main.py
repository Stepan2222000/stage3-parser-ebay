"""
Главная точка входа photo_eb.
Запускает воркеров для парсинга листингов по item_id.
"""
import asyncio
import logging
import re
import signal
from typing import List, Optional

import aiohttp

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
from .database import queries as db_queries

logger = get_logger(__name__)

THUMBNAIL_SELECTORS = [
    ".ux-image-grid-container img",
    ".filmstrip img",
    "button.ux-image-grid-item img",
    '[class*="image-grid"] img',
]
SIZE_PATTERN = re.compile(r"s-l\d+")
TARGET_SIZE = "s-l1600"


class Application:
    """Главный класс приложения."""

    def __init__(self):
        self.shutdown_event = asyncio.Event()
        self.workers: List[asyncio.Task] = []
        self.active_workers_count = 0
        self.cleanup_task: Optional[asyncio.Task] = None

    async def startup(self):
        """Инициализация приложения."""
        logger.info(f"Инициализация воркеров: сервер={config.server_id}, воркеров={config.workers_count}")

        if not await Database.is_connected():
            raise RuntimeError("Не удалось подключиться к базе данных")

        logger.info("Подключение к базе данных установлено")
        await start_db_logging(database_module)

        logger.info("Очистка зависших ресурсов")
        await ProxyManager.cleanup_stale_locks(config.server_id)
        await TaskManager.cleanup_stale_tasks()

        proxy_stats = await ProxyManager.get_stats()
        logger.info(
            f"Статистика прокси: всего={proxy_stats['total']}, "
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

        logger.info(f"Воркер запущен: {worker_id}")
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
                            await asyncio.sleep(5)
                            continue
                        try:
                            await browser_manager.create(proxy)
                        except Exception as e:
                            logger.warning(
                                f"[{worker_id}] Не удалось создать браузер, освобождаем прокси и повторяем: {e}"
                            )
                            try:
                                await browser_manager.close()
                            except Exception as close_err:
                                logger.warning(
                                    f"[{worker_id}] Ошибка закрытия браузера после неудачного create(): {close_err}"
                                )
                            await proxy_manager.release_proxy()
                            await asyncio.sleep(1)
                            continue

                    task_type, task = await task_manager.get_next_task()
                    if not task:
                        await asyncio.sleep(2)
                        continue

                    if task_type == "listing":
                        await self._process_listing(
                            task,
                            browser_manager,
                            task_manager,
                            proxy_manager,
                            cf_handler,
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
                    proxy_error_types = {
                        "clientproxyconnectionerror",
                        "clienthttpproxyerror",
                        "proxyconnectionerror",
                        "proxyerror",
                    }
                    proxy_error_patterns = [
                        "err_proxy_connection_failed",
                        "err_tunnel_connection_failed",
                        "proxy authentication",
                        "proxy auth",
                        "proxyconnect",
                        "tunnel connection failed",
                        "407 proxy authentication required",
                        "proxy authentication required",
                        "proxy authentication failed",
                    ]

                    await task_manager.return_current_task()

                    if any(err in error_msg for err in browser_errors):
                        logger.warning(
                            f"[{worker_id}] Браузер упал, пересоздаём (НЕ замораживаем прокси): {e}"
                        )
                        await browser_manager.close()
                        await proxy_manager.release_proxy()
                    elif (
                        type(e).__name__.lower() in proxy_error_types
                        or any(err in error_msg for err in proxy_error_patterns)
                        or re.search(r"\b407\b", error_msg)
                    ):
                        logger.warning(
                            f"[{worker_id}] Прокси-связанная ошибка, замораживаем прокси: {e}"
                        )
                        await proxy_manager.freeze_proxy(str(e))
                        await browser_manager.close()
                    else:
                        logger.error(f"[{worker_id}] Ошибка в цикле: {e}")
                        await browser_manager.close()
                        await proxy_manager.release_proxy()

        finally:
            self.active_workers_count -= 1
            await browser_manager.close()
            await proxy_manager.release_proxy()
            logger.info(f"Воркер остановлен: {worker_id}")

    async def _parse_gallery(self, page) -> List[str]:
        """
        Извлечь URL изображений из галереи eBay.
        """
        image_elements = []
        used_selector = None
        for selector in THUMBNAIL_SELECTORS:
            image_elements = await page.query_selector_all(selector)
            if image_elements:
                used_selector = selector
                break

        if not image_elements:
            logger.info("Галерея не найдена")
            return []

        urls: List[str] = []
        for img in image_elements:
            alt = (await img.get_attribute("alt")) or ""
            src = (await img.get_attribute("src")) or ""

            alt_lower = alt.lower()
            if "picture" not in alt_lower or "video" in alt_lower:
                continue
            if not src:
                continue

            full_url = SIZE_PATTERN.sub(TARGET_SIZE, src)
            urls.append(full_url)

            if len(urls) >= config.photo_limit:
                break

        logger.info(f"Найдено изображений: {len(urls)}")
        return urls

    async def _download_images(self, urls: List[str]) -> List[dict]:
        """
        Скачать изображения по URL с параллельной загрузкой и retry.
        """
        if not urls:
            return []

        parallel = max(1, config.parallel_downloads)
        semaphore = asyncio.Semaphore(parallel)
        timeout = aiohttp.ClientTimeout(total=30)

        async def fetch(url: str, session: aiohttp.ClientSession) -> Optional[bytes]:
            async with session.get(url, timeout=timeout) as resp:
                if resp.status == 200:
                    data = await resp.read()
                    return data if data else None
            return None

        async def download_one(url: str) -> Optional[dict]:
            attempt = 0
            delay = config.initial_delay
            last_error: Optional[str] = None

            while attempt <= config.max_retries:
                try:
                    async with semaphore:
                        data = await fetch(url, session)
                    if data:
                        return {"url": url, "data": data, "file_size": len(data)}

                    if url.endswith(".webp"):
                        alt_url = f"{url[:-5]}.jpg"
                        async with semaphore:
                            data = await fetch(alt_url, session)
                        if data:
                            return {"url": url, "data": data, "file_size": len(data)}
                except Exception as e:
                    last_error = str(e)

                attempt += 1
                if attempt > config.max_retries:
                    break

                await asyncio.sleep(delay)
                delay = min(config.max_delay, delay * config.multiplier)

            logger.warning(f"Не удалось скачать изображение: {url}")
            return None

        async with aiohttp.ClientSession() as session:
            tasks = [download_one(url) for url in urls]
            results = await asyncio.gather(*tasks)

        downloaded = [r for r in results if r]
        logger.info(f"Скачано изображений: {len(downloaded)}/{len(urls)}")
        return downloaded

    async def _save_photos(self, item_id: str, photos: List[dict], conn=None) -> bool:
        """
        Сохранить фото в БД одним batch INSERT.
        """
        if not photos:
            return False

        item_ids = [item_id] * len(photos)
        photo_numbers = list(range(1, len(photos) + 1))
        original_urls = [p["url"] for p in photos]
        file_sizes = [p["file_size"] for p in photos]
        photo_data = [p["data"] for p in photos]

        try:
            if conn is not None:
                await conn.execute(
                    db_queries.PHOTO_INSERT_BATCH,
                    item_ids,
                    photo_numbers,
                    original_urls,
                    file_sizes,
                    photo_data,
                )
            else:
                await Database.execute(
                    db_queries.PHOTO_INSERT_BATCH,
                    item_ids,
                    photo_numbers,
                    original_urls,
                    file_sizes,
                    photo_data,
                )
            logger.info(f"Фото сохранены в БД: {len(photos)}")
            return True
        except Exception as e:
            logger.error(f"Ошибка сохранения фото в БД: {e}")
            if conn is not None:
                raise
            return False

    async def _process_listing(
        self,
        task: dict,
        browser_manager: BrowserManager,
        task_manager: TaskManager,
        proxy_manager: ProxyManager,
        cf_handler: CloudflareHandler
    ):
        """
        Полный pipeline обработки листинга: навигация -> проверка страницы ->
        парсинг галереи -> загрузка фото -> сохранение -> завершение задачи.
        """
        item_id = task["item_id"]

        set_task_context(item_id=item_id, component="listing")
        logger.info(f"Обработка объявления: {item_id}")

        try:
            logger.info(f"Навигация к странице: {item_id}")
            url = f"https://www.ebay.com/itm/{item_id}"
            _, nav_timings = await cf_handler.handle_navigation(
                browser_manager.page,
                url,
                proxy_manager
            )

            page = browser_manager.page
            if not page:
                raise RuntimeError("Browser page is not initialized")

            if await cf_handler.is_error_page(page):
                result = "not_found"
                await task_manager.complete_listing_task(task["id"], result=result)
                logger.info(f"Объявление не найдено: {item_id}")
                return

            if await cf_handler.is_item_deleted_page(page):
                result = "item_deleted"
                await task_manager.complete_listing_task(task["id"], result=result)
                logger.info(f"Объявление удалено: {item_id}")
                return

            current_url = page.url or ""
            if item_id not in current_url and "/itm/" not in current_url:
                logger.warning(f"Неожиданный тип страницы, возврат задачи: {item_id}")
                await task_manager.return_current_task()
                return

            logger.info(f"Парсинг галереи: {item_id}")
            try:
                image_urls = await self._parse_gallery(page)
            except Exception as e:
                logger.error(f"Ошибка парсинга галереи: {item_id}, {e}")
                await task_manager.return_current_task()
                return

            if not image_urls:
                result = "no_images"
                await task_manager.complete_listing_task(task["id"], result=result)
                logger.info(f"Нет изображений: {item_id}")
                return

            logger.info(f"Загрузка фото: {item_id} ({len(image_urls)} изображений)")
            photos = await self._download_images(image_urls)
            if not photos:
                logger.warning(f"Не удалось скачать фото: {item_id}")
                await task_manager.return_current_task()
                return

            logger.info(f"Сохранение фото: {item_id} ({len(photos)} фото)")
            result = "completed"
            try:
                async with Database.transaction() as conn:
                    saved = await self._save_photos(item_id, photos, conn=conn)
                    if not saved:
                        raise RuntimeError("Фото не сохранены")
                    await task_manager.complete_listing_task(
                        task["id"], result=result, conn=conn, finalize=False
                    )
            except Exception as e:
                logger.error(f"Ошибка сохранения фото/завершения задачи: {item_id}, {e}")
                await task_manager.return_current_task()
                return

            task_manager.finalize_listing_task(task["id"], result=result)
            logger.info(f"Завершено: {item_id} ({len(photos)} фото сохранено)")
        finally:
            clear_task_context()


def main():
    """Entry point."""
    setup_logging()
    app = Application()
    asyncio.run(app.run())


if __name__ == "__main__":
    main()
