"""
Менеджер браузера Camoufox.
Создание браузера с прокси, fingerprint, geoip.
"""
from typing import Optional, Union
from camoufox.async_api import AsyncCamoufox
from playwright.async_api import Page

from ..config import config
from ..proxy.manager import ProxyInfo
from ..utils.logging import get_logger

logger = get_logger(__name__)


class BrowserManager:
    """Управление браузером Camoufox."""

    def __init__(self, worker_id: str):
        self.worker_id = worker_id
        self._browser: Optional[AsyncCamoufox] = None
        self._page: Optional[Page] = None

    @property
    def page(self) -> Optional[Page]:
        """Текущая страница браузера."""
        return self._page

    @property
    def is_open(self) -> bool:
        """Браузер открыт."""
        return self._browser is not None and self._page is not None

    async def create(self, proxy: Optional[ProxyInfo]) -> Page:
        """
        Создать браузер с прокси.

        Args:
            proxy: ProxyInfo с данными прокси или None для прямого подключения

        Returns:
            Page объект Playwright
        """
        # Закрываем предыдущий браузер если есть
        if self._browser:
            await self.close()

        # Определяем режим headless
        headless = self._get_headless_mode()

        # Параметры прокси для Camoufox
        proxy_dict = proxy.to_playwright_format() if proxy else None

        proxy_label = f"{proxy.host}:{proxy.port}" if proxy else "direct"
        logger.info(
            f"[{self.worker_id}] Создание браузера: "
            f"headless={headless}, proxy={proxy_label}"
        )

        # Определяем geoip - передаём IP прокси для определения локации
        geoip_value = proxy.host if proxy and config.browser_geoip else False

        # Создаём контекст Camoufox
        # window=(1280, 720) - фиксированный размер окна для отладки
        camoufox_kwargs = {
            "headless": headless,
            "geoip": geoip_value,  # IP прокси для определения локации
            "humanize": config.browser_humanize,  # True - имитация мыши
            "os": config.browser_os,  # "windows"
            "window": (1280, 800),  # Нормальный размер окна
            # === ОПТИМИЗАЦИЯ: Кэширование и блокировка ===
            "enable_cache": True,  # Кэширование JS/CSS между запросами
            "block_images": False,  # Изображения НЕ блокируем (нужны для галереи)
        }
        if proxy_dict:
            camoufox_kwargs["proxy"] = proxy_dict

        self._browser = await AsyncCamoufox(**camoufox_kwargs).__aenter__()

        # Создаём страницу
        self._page = await self._browser.new_page()

        # NOTE: route-блокировка отключена, т.к. она отключает HTTP кэш браузера
        # Используем встроенный кэш браузера; изображения не блокируем
        # См. https://github.com/microsoft/playwright/issues/7220

        # Устанавливаем viewport
        await self._page.set_viewport_size({"width": 1280, "height": 800})

        # Уменьшаем zoom для лучшего обзора (только для отладки headless=False)
        if not headless:
            await self._page.add_init_script("document.addEventListener('DOMContentLoaded', () => { document.body.style.zoom = '0.67'; });")

        # Устанавливаем таймаут
        self._page.set_default_timeout(config.page_timeout * 1000)

        logger.info(f"[{self.worker_id}] Браузер создан")
        return self._page

    def _get_headless_mode(self) -> Union[str, bool]:
        """
        Определить режим headless.

        Returns:
            "virtual" | True | False
        """
        mode = config.headless_mode.lower()
        if mode == "virtual":
            return "virtual"  # Virtual display (боевой режим)
        elif mode == "true":
            return True  # Обычный headless
        else:
            return False  # Видимый браузер (дебаг)

    async def _block_resources(self, route, request):
        """
        Блокировка ненужных ресурсов для ускорения загрузки.

        Блокируем:
        - stylesheet (CSS) - не нужны для парсинга
        - image - картинки не нужны
        - font - шрифты не нужны
        - media - видео/аудио не нужны

        Оставляем:
        - document (HTML) - структура страницы
        - script (JS) - нужен для интерактивных элементов (ZIP)
        - xhr/fetch - AJAX запросы (динамический контент)
        """
        resource_type = request.resource_type

        # Блокируем ненужные ресурсы
        blocked_types = {"stylesheet", "image", "font", "media", "other"}

        if resource_type in blocked_types:
            await route.abort()
        else:
            await route.continue_()

    async def close(self):
        """Закрыть браузер."""
        if self._browser:
            try:
                await self._browser.__aexit__(None, None, None)
                logger.info(f"[{self.worker_id}] Браузер закрыт")
            except Exception as e:
                logger.error(f"[{self.worker_id}] Ошибка закрытия браузера: {e}")
            finally:
                self._browser = None
                self._page = None

    async def take_debug_screenshot(self, reason: str = "error") -> str:
        """
        Сделать отладочный скриншот.

        Args:
            reason: Причина скриншота (для имени файла)

        Returns:
            Путь к скриншоту или пустая строка при ошибке
        """
        if not self._page:
            return ""

        try:
            import os
            from datetime import datetime

            screenshots_dir = config.screenshots_dir
            os.makedirs(screenshots_dir, exist_ok=True)

            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"{self.worker_id}_{reason}_{timestamp}.png"
            filepath = os.path.join(screenshots_dir, filename)

            await self._page.screenshot(path=filepath, full_page=True)
            logger.info(f"[{self.worker_id}] Скриншот сохранён: {filename}")

            return filepath
        except Exception as e:
            logger.warning(f"[{self.worker_id}] Не удалось сделать скриншот: {e}")
            return ""

    async def navigate(self, url: str) -> bool:
        """
        Перейти на URL.

        Args:
            url: URL для перехода

        Returns:
            True если успешно
        """
        if not self._page:
            raise RuntimeError("Браузер не создан")

        try:
            await self._page.goto(url, wait_until="domcontentloaded")
            return True
        except Exception as e:
            logger.error(f"[{self.worker_id}] Ошибка навигации на {url}: {e}")
            return False
