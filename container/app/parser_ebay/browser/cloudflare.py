"""
Обработка Cloudflare challenge на eBay.
Детекция и ожидание прохождения.
Умная загрузка страниц с детекцией контента.
"""
import asyncio
import time
from typing import Tuple, Dict
from playwright.async_api import Page, TimeoutError as PlaywrightTimeout

import logging

from ..config import config
from ..proxy.manager import ProxyManager
from ..utils.logging import get_logger, log_event, set_task_context

logger = get_logger(__name__)

# Максимальное время ожидания загрузки страницы (секунды)
MAX_PAGE_LOAD_TIMEOUT = 120  # 2 минуты (было 3)
# Интервал проверки контента - ОПТИМИЗИРОВАНО
CHECK_INTERVAL_FAST = 0.3  # первые проверки - быстрые
CHECK_INTERVAL_SLOW = 2.0  # после 10 сек - медленнее
FAST_CHECK_DURATION = 10   # сколько секунд проверять быстро


class CloudflareError(Exception):
    """Ошибка прохождения Cloudflare."""
    pass


class PageLoadError(Exception):
    """Ошибка загрузки страницы (таймаут или нет контента)."""
    pass


class CloudflareHandler:
    """Обработчик Cloudflare challenge и умная загрузка страниц."""

    # Признаки CF challenge страницы (URL)
    CF_URL_PATTERNS = [
        "/splashui/challenge",
        "/splashui/captcha",
    ]

    # Признаки CF challenge страницы (title)
    CF_TITLE_PATTERNS = [
        "Pardon Our Interruption",
        "Just a moment",
        "Checking your browser",
        "Security Check",
    ]

    # Признаки успешно загруженной страницы eBay
    EBAY_CONTENT_SELECTORS = [
        # Страница товара (listing)
        'div[data-testid="x-item-title"]',
        '#mainContent',
        '.x-item-title',
        # Страница поиска (catalog) - актуальные селекторы 2025
        '.srp-results',
        'li.s-card',      # Актуальный селектор карточек товаров
        '.s-item',        # Старый селектор (для совместимости)
        '#srp-river-results',
        # Общие признаки eBay
        '#gh-logo',
        '.gh-logo',
    ]

    # Признаки страницы без результатов (используем для not_found)
    NOT_FOUND_TEXT_PATTERNS = [
        "no exact matches found",
        "save this search to receive email alerts and notifications when new items are available",
        "0 results",
    ]

    ITEM_DELETED_TITLE_PATTERNS = [
        "this listing was ended",
        "this listing has ended",
        "this item is no longer available",
        "this listing is no longer available",
    ]

    ITEM_DELETED_TEXT_PATTERNS = [
        "this listing was ended",
        "this listing has ended",
        "this item is no longer available",
        "this listing is no longer available",
        "this listing was removed",
        "this item has been removed",
        "we're sorry, this item is no longer available",
    ]

    def __init__(self, worker_id: str):
        self.worker_id = worker_id

    async def is_cloudflare_page(self, page: Page) -> bool:
        """
        Проверить, является ли страница CF challenge.
        """
        try:
            # Проверка URL
            url = page.url.lower()
            for pattern in self.CF_URL_PATTERNS:
                if pattern in url:
                    logger.debug(f"[{self.worker_id}] CF detected by URL: {url}")
                    return True

            # Проверка title
            title = await page.title()
            for pattern in self.CF_TITLE_PATTERNS:
                if pattern.lower() in title.lower():
                    logger.debug(f"[{self.worker_id}] CF detected by title: {title}")
                    return True

            return False

        except Exception:
            return False

    async def is_ebay_content_loaded(self, page: Page) -> bool:
        """
        Проверить, загружен ли контент eBay.

        Returns:
            True если на странице есть признаки контента eBay
        """
        try:
            for selector in self.EBAY_CONTENT_SELECTORS:
                try:
                    element = await page.query_selector(selector)
                    if element:
                        return True
                except Exception:
                    continue
            return False
        except Exception:
            return False

    async def is_error_page(self, page: Page) -> bool:
        """
        Проверить, является ли страница "не найдено" (0 результатов).
        """
        try:
            body_text = await page.inner_text("body")
            body_lower = " ".join(body_text.lower().split())
            if any(pattern in body_lower for pattern in self.NOT_FOUND_TEXT_PATTERNS):
                return True

            return False
        except Exception:
            return False

    async def is_item_deleted_page(self, page: Page) -> bool:
        """
        Проверить, является ли страница удаленным/закрытым товаром.
        """
        try:
            title = await page.title()
            title_lower = title.lower()
            if any(pattern in title_lower for pattern in self.ITEM_DELETED_TITLE_PATTERNS):
                return True

            body_text = await page.inner_text("body")
            body_lower = body_text.lower()
            if any(pattern in body_lower for pattern in self.ITEM_DELETED_TEXT_PATTERNS):
                return True

            return False
        except Exception:
            return False

    async def wait_for_challenge(
        self,
        page: Page,
        proxy_manager: ProxyManager
    ) -> Tuple[bool, float]:
        """
        Ждать прохождения CF challenge.

        Returns:
            (success, wait_time_seconds)
        """
        set_task_context(component="cloudflare")

        task_type = "listing"

        log_event(logger, logging.WARNING, "cloudflare_detected",
                  "Обнаружен Cloudflare challenge",
                  max_wait=config.cloudflare_wait_seconds,
                  task_type=task_type)
        t_start = time.perf_counter()

        for i in range(config.cloudflare_wait_seconds):
            await asyncio.sleep(1)

            if not await self.is_cloudflare_page(page):
                wait_time = time.perf_counter() - t_start

                log_event(logger, logging.INFO, "cloudflare_passed",
                          f"Cloudflare пройден за {wait_time:.1f} сек",
                          duration=round(wait_time, 2),
                          task_type=task_type)
                await proxy_manager.reset_cloudflare_fails()
                return True, wait_time

            if (i + 1) % 10 == 0:
                logger.debug(
                    f"[{self.worker_id}] CF ожидание: {i+1}/{config.cloudflare_wait_seconds} сек"
                )

        # Вычисляем время ожидания при таймауте
        wait_time = time.perf_counter() - t_start

        # Увеличиваем счётчик CF неудач (заморозка только после 10 попыток)
        should_freeze = await proxy_manager.increment_cloudflare_fail()
        current_count = proxy_manager.current_proxy.cloudflare_fail_count if proxy_manager.current_proxy else 0

        log_event(logger, logging.WARNING, "cloudflare_timeout",
                  f"Cloudflare НЕ пройден за {wait_time:.1f} сек",
                  duration=round(wait_time, 2),
                  fail_count=current_count,
                  max_retries=config.cloudflare_max_retries,
                  will_freeze=should_freeze,
                  task_type=task_type)

        if should_freeze:
            # Достигнут лимит (10 попыток) - прокси заморожен в increment_cloudflare_fail
            raise CloudflareError(
                f"Cloudflare challenge не пройден, прокси заморожен после "
                f"{config.cloudflare_max_retries} попыток"
            )
        else:
            # Ещё есть попытки - выбрасываем PageLoadError для retry с другим прокси
            remaining = config.cloudflare_max_retries - current_count
            raise PageLoadError(
                f"Cloudflare timeout ({config.cloudflare_wait_seconds}s), "
                f"неудач: {current_count}/{config.cloudflare_max_retries}, осталось попыток: {remaining}"
            )

    async def handle_navigation(
        self,
        page: Page,
        url: str,
        proxy_manager: ProxyManager
    ) -> Tuple[bool, Dict[str, float]]:
        """
        Умная навигация с детекцией контента.

        ОПТИМИЗИРОВАНО: Проверяем сразу после goto, затем с адаптивным интервалом.
        Первые 10 сек - проверка каждые 0.3 сек (быстро ловим загрузку).
        После 10 сек - проверка каждые 2 сек (экономим CPU).

        Args:
            page: Playwright Page
            url: URL для перехода
            proxy_manager: Менеджер прокси

        Returns:
            (True, timings_dict) если успешно

        Raises:
            CloudflareError если CF не пройден
            PageLoadError если страница не загрузилась
        """
        logger.debug(f"[{self.worker_id}] Загрузка: {url}")
        timings: Dict[str, float] = {}
        cloudflare_time = 0.0

        # === 1. page.goto() ===
        t_goto_start = time.perf_counter()
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        except PlaywrightTimeout:
            logger.warning(f"[{self.worker_id}] Даже начальная загрузка не прошла за 60 сек")
            raise PageLoadError("Initial navigation timeout (60s)")
        except Exception as e:
            raise PageLoadError(f"Navigation error: {e}")
        timings['page_goto'] = time.perf_counter() - t_goto_start

        # === 2. Ожидание контента ===
        t_content_start = time.perf_counter()
        start_time = time.monotonic()

        # === ОПТИМИЗАЦИЯ: Проверяем СРАЗУ после goto ===
        check_result = await self._check_page_state_with_cf_time(page, proxy_manager, 0)
        if check_result[0] is True:
            timings['content_wait'] = time.perf_counter() - t_content_start
            timings['cloudflare'] = check_result[1]  # CF time (0 if no CF)
            elapsed = time.monotonic() - start_time
            logger.debug(f"[{self.worker_id}] Контент загружен СРАЗУ за {elapsed:.1f} сек")
            return True, timings

        # Адаптивный цикл ожидания
        elapsed = 0.0
        last_log_time = 0.0

        while elapsed < MAX_PAGE_LOAD_TIMEOUT:
            # Адаптивный интервал: быстро первые 10 сек, потом медленнее
            if elapsed < FAST_CHECK_DURATION:
                interval = CHECK_INTERVAL_FAST
            else:
                interval = CHECK_INTERVAL_SLOW

            await asyncio.sleep(interval)
            elapsed = time.monotonic() - start_time

            # Проверка состояния страницы
            check_result = await self._check_page_state_with_cf_time(page, proxy_manager, elapsed)
            if check_result[0] is True:
                # Вычитаем ВСЁ время Cloudflare из content_wait
                total_cf_time = cloudflare_time + check_result[1]
                timings['content_wait'] = time.perf_counter() - t_content_start - total_cf_time
                timings['cloudflare'] = total_cf_time
                return True, timings
            elif check_result[0] == "cloudflare":
                # После CF challenge сбрасываем таймер (даём время на загрузку)
                cloudflare_time += check_result[1]
                continue

            # Логируем прогресс каждые 15 сек
            if elapsed - last_log_time >= 15:
                last_log_time = elapsed
                logger.info(
                    f"[{self.worker_id}] Ожидание контента: {elapsed:.0f}/{MAX_PAGE_LOAD_TIMEOUT} сек"
                )

        # Не загрузилось
        logger.warning(
            f"[{self.worker_id}] Страница не загрузилась за {MAX_PAGE_LOAD_TIMEOUT} сек: {url}"
        )
        raise PageLoadError(f"Page load timeout ({MAX_PAGE_LOAD_TIMEOUT}s)")

    async def _check_page_state_with_cf_time(
        self,
        page: Page,
        proxy_manager: ProxyManager,
        elapsed: float
    ) -> Tuple[any, float]:
        """
        Проверка состояния страницы с возвратом времени CF.

        Returns:
            (True, cf_time) - контент загружен
            ("cloudflare", cf_time) - был CF, ждали
            (None, 0) - ничего не определено, продолжаем
        """
        # 1. Проверка на Cloudflare
        if await self.is_cloudflare_page(page):
            success, cf_time = await self.wait_for_challenge(page, proxy_manager)
            return "cloudflare", cf_time

        # 2. Проверка на страницу без результатов
        if await self.is_error_page(page):
            logger.debug(f"[{self.worker_id}] Страница без результатов за {elapsed:.1f} сек")
            return True, 0.0

        # 3. Проверка на контент eBay
        if await self.is_ebay_content_loaded(page):
            logger.debug(f"[{self.worker_id}] Контент eBay загружен за {elapsed:.1f} сек")
            return True, 0.0

        return None, 0.0
