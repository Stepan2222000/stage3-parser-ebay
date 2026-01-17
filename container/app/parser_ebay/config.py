"""
Конфигурация eBay Parser.
Значения по умолчанию переопределяются через переменные окружения.
"""
import os
from dataclasses import dataclass
from datetime import datetime
from dotenv import load_dotenv

# Загружаем .env файл
load_dotenv()
from typing import Tuple


@dataclass
class Config:
    """Конфигурация приложения."""

    # === Воркеры ===
    workers_count: int = 15

    # === База данных ===
    # ОПТИМИЗАЦИЯ: PgBouncer (порт 6432) + увеличен пул для 2+ серверов × 15 воркеров
    database_url: str = "postgresql://admin:Password123@81.30.105.134:6432/ebay_the_newestt"
    db_min_pool_size: int = 10
    db_max_pool_size: int = 30
    db_command_timeout: int = 60

    # === Прокси ===
    proxy_freeze_hours: int = 24
    cloudflare_max_retries: int = 10
    cloudflare_wait_seconds: int = 30

    # === Парсинг ===
    page_timeout: int = 60
    poll_interval: int = 5
    progress_timeout: int = 600

    # === Задержки (мин, макс секунд) ===
    delay_between_requests: Tuple[int, int] = (0, 0)

    # === Идентификация ===
    server_id: str = "server-1"
    batch_id: str = ""  # ID батча (автогенерируется если не передан)

    # === Graceful shutdown ===
    shutdown_timeout: int = 30

    # === Photo download ===
    parallel_downloads: int = 5
    max_retries: int = 3
    initial_delay: float = 1.0
    max_delay: float = 10.0
    multiplier: float = 2.0
    photo_limit: int = 12
    photo_ttl: int = 30  # days

    # === Браузер ===
    headless_mode: str = "virtual"  # "virtual" (боевой) | "false" (дебаг) | "true" (обычный headless)
    browser_humanize: bool = True
    browser_geoip: bool = True
    browser_os: str = "windows"  # windows | macos | linux

    @classmethod
    def from_env(cls) -> "Config":
        """Загрузка конфигурации из переменных окружения."""

        # Парсинг задержек из строки "1,3" в tuple (1, 3)
        def parse_delay(env_var: str, default: Tuple[int, int]) -> Tuple[int, int]:
            val = os.getenv(env_var)
            if val:
                parts = val.split(",")
                if len(parts) == 2:
                    return (int(parts[0]), int(parts[1]))
            return default

        return cls(
            workers_count=int(os.getenv("WORKERS_COUNT", "15")),
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://admin:Password123@81.30.105.134:6432/ebay_the_newestt"
            ),
            db_min_pool_size=int(os.getenv("DB_MIN_POOL_SIZE", "10")),
            db_max_pool_size=int(os.getenv("DB_MAX_POOL_SIZE", "30")),
            db_command_timeout=int(os.getenv("DB_COMMAND_TIMEOUT", "60")),
            proxy_freeze_hours=int(os.getenv("PROXY_FREEZE_HOURS", "24")),
            cloudflare_max_retries=int(os.getenv("CLOUDFLARE_MAX_RETRIES", "10")),
            cloudflare_wait_seconds=int(os.getenv("CLOUDFLARE_WAIT_SECONDS", "30")),
            page_timeout=int(os.getenv("PAGE_TIMEOUT", "60")),
            poll_interval=int(os.getenv("POLL_INTERVAL", "5")),
            progress_timeout=int(os.getenv("PROGRESS_TIMEOUT", "600")),
            delay_between_requests=parse_delay("DELAY_BETWEEN_REQUESTS", (0, 0)),
            server_id=os.getenv("SERVER_ID", "server-1"),
            # BATCH_ID: используем из окружения или генерируем новый
            batch_id=os.getenv("BATCH_ID") or f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            shutdown_timeout=int(os.getenv("SHUTDOWN_TIMEOUT", "30")),
            parallel_downloads=int(os.getenv("PARALLEL_DOWNLOADS", "5")),
            max_retries=int(os.getenv("MAX_RETRIES", "3")),
            initial_delay=float(os.getenv("INITIAL_DELAY", "1")),
            max_delay=float(os.getenv("MAX_DELAY", "10")),
            multiplier=float(os.getenv("MULTIPLIER", "2")),
            photo_limit=int(os.getenv("PHOTO_LIMIT", "12")),
            photo_ttl=int(os.getenv("PHOTO_TTL", "30")),
            headless_mode=os.getenv("HEADLESS_MODE", "virtual"),
            browser_humanize=os.getenv("BROWSER_HUMANIZE", "true").lower() == "true",
            browser_geoip=os.getenv("BROWSER_GEOIP", "true").lower() == "true",
            browser_os=os.getenv("BROWSER_OS", "windows"),
        )


# Глобальный экземпляр конфигурации
config = Config.from_env()
