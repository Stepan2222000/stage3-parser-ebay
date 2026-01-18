"""
EbayPhotoController — orchestrates eBay photo loading for a list of item_id.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

from ..container.app.parser_ebay.config import config
from ..container.app.parser_ebay.database.connection import Database
from ..container.app.parser_ebay.database import queries as db_queries
from ..container.app.parser_ebay.tasks.manager import TaskManager
from ..container.app.parser_ebay.utils.logging import get_logger
from .deployer import Deployer, load_servers_config, wait_workers_ready

logger = get_logger(__name__)

DEFAULT_SERVERS_YAML = Path(__file__).parent / "servers.yaml"
DEFAULT_PROXIES_FILE = Path(__file__).parent / "proxies.txt"
DEFAULT_CONTAINER_PATH = Path(__file__).parent.parent / "container"

ACTIVE_STATUSES = {"pending", "in_progress"}
FINAL_BLOCKED = {"failed", "photo_blocked", "no_images"}
FINAL_DELETED = {"item_deleted", "not_found"}
FINAL_TIMEOUT = {"timeout"}


@dataclass
class EbayPhotoRequest:
    item_ids: List[str]


@dataclass
class EbayPhotoResult:
    success_count: int
    error_count: int
    blocked_item_ids: List[str] = field(default_factory=list)
    deleted_item_ids: List[str] = field(default_factory=list)
    timeout_item_ids: List[str] = field(default_factory=list)


@dataclass
class FilterResult:
    missing_item_ids: List[str]
    existing_photo_ids: List[str]
    active_task_ids: List[str]


class EbayPhotoController:
    """Controller for eBay photo loading pipeline."""

    def __init__(
        self,
        servers_yaml_path: Optional[str] = None,
        container_path: Optional[str] = None,
        proxies_path: Optional[str] = None,
    ):
        self.servers_yaml_path = Path(servers_yaml_path) if servers_yaml_path else DEFAULT_SERVERS_YAML
        self.container_path = Path(container_path) if container_path else DEFAULT_CONTAINER_PATH
        self.proxies_path = Path(proxies_path) if proxies_path else DEFAULT_PROXIES_FILE

    async def start(self, request: EbayPhotoRequest) -> EbayPhotoResult:
        """@alg: ebay-photo-parser/ebay-controller-start"""
        item_ids = self._normalize_item_ids(request.item_ids)
        if not item_ids:
            logger.info("EbayPhotoController: empty item_ids, nothing to do")
            return EbayPhotoResult(success_count=0, error_count=0)

        logger.info(f"Получено объявлений: {len(item_ids)}")

        logger.info("Фильтрация существующих данных")
        filter_result = await self.filter_existing(item_ids)

        logger.info("Загрузка прокси")
        await self.reload_proxies()

        if len(filter_result.existing_photo_ids) == len(item_ids):
            logger.info("Все фото уже существуют, пропуск обработки")
            return EbayPhotoResult(
                success_count=len(item_ids),
                error_count=0,
                blocked_item_ids=[],
                deleted_item_ids=[],
            )

        logger.info("Создание задач")
        created_ids = await self.create_tasks(filter_result.missing_item_ids)
        item_ids_to_wait = set(filter_result.active_task_ids) | set(created_ids)

        if filter_result.missing_item_ids and len(created_ids) < len(filter_result.missing_item_ids):
            # Re-check for tasks that appeared between filter and create
            extra_active = await self._fetch_active_tasks(filter_result.missing_item_ids)
            item_ids_to_wait.update(extra_active)

        if not item_ids_to_wait:
            logger.info("Нет задач для ожидания, возврат существующих фото")
            return EbayPhotoResult(
                success_count=len(filter_result.existing_photo_ids),
                error_count=0,
                blocked_item_ids=[],
                deleted_item_ids=[],
            )

        logger.info("Развертывание воркеров")
        await self.ensure_workers(expected_items=len(item_ids_to_wait))

        logger.info("Ожидание завершения")
        await self.wait_completion(list(item_ids_to_wait))

        logger.info("Сбор результатов")
        collected = await self.collect_results(list(item_ids_to_wait), original_order=item_ids)

        return self.build_result(
            existing_photo_ids=filter_result.existing_photo_ids,
            completed_ids=collected["completed"],
            blocked_item_ids=collected["blocked"],
            deleted_item_ids=collected["deleted"],
            timeout_item_ids=collected["timeout"],
        )

    async def filter_existing(self, item_ids: List[str]) -> FilterResult:
        """@alg: ebay-photo-parser/ebay-controller-filter-existing"""
        unique_ids = self._normalize_item_ids(item_ids)
        if not unique_ids:
            return FilterResult([], [], [])

        try:
            photo_rows = await Database.fetch(db_queries.PHOTO_EXISTS_BATCH, unique_ids)
            existing_photo_ids = {row["item_id"] for row in photo_rows} if photo_rows else set()

            task_rows = await Database.fetch(db_queries.TASK_STATUS_BATCH, unique_ids)
            active_task_ids = {
                row["item_id"] for row in task_rows
                if row.get("status") in ACTIVE_STATUSES
            }
        except Exception as e:
            logger.error(f"Ошибка проверки БД: {e}")
            raise

        missing_item_ids = [
            item_id for item_id in unique_ids
            if item_id not in existing_photo_ids and item_id not in active_task_ids
        ]

        logger.info(
            f"Фильтрация: всего={len(unique_ids)}, "
            f"существующие={len(existing_photo_ids)}, "
            f"активные_задачи={len(active_task_ids)}, "
            f"требуют_обработки={len(missing_item_ids)}"
        )

        return FilterResult(
            missing_item_ids=missing_item_ids,
            existing_photo_ids=self._preserve_order(unique_ids, existing_photo_ids),
            active_task_ids=self._preserve_order(unique_ids, active_task_ids),
        )

    async def reload_proxies(self) -> int:
        """
        Load proxies from file and replace existing proxies in DB.
        """
        if not self.proxies_path.exists():
            raise FileNotFoundError(f"proxies.txt not found: {self.proxies_path}")

        proxies: List[str] = []
        for line in self.proxies_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split(":")
            if len(parts) < 4:
                logger.warning(f"Invalid proxy format, skipping: {line}")
                continue
            proxies.append(line)

        if not proxies:
            raise ValueError(f"No valid proxies in {self.proxies_path}")

        unique_proxies = list(dict.fromkeys(proxies))

        insert_sql = """
            INSERT INTO proxies (
                proxy_string,
                is_frozen,
                frozen_until,
                cloudflare_fail_count,
                is_active,
                worker_id,
                server_id,
                last_used,
                created_at
            )
            SELECT proxy_string, FALSE, NULL, 0, FALSE, NULL, NULL, NULL, NOW()
            FROM UNNEST($1::text[]) AS proxy_string
        """
        async with Database.transaction() as conn:
            await conn.execute("TRUNCATE http_logs, proxies RESTART IDENTITY")
            await conn.execute(insert_sql, unique_proxies)

        logger.info(
            f"Прокси загружены: {len(unique_proxies)} из {self.proxies_path.name}"
        )
        return len(unique_proxies)

    async def create_tasks(self, item_ids: List[str]) -> List[str]:
        """@alg: ebay-photo-parser/ebay-controller-create-tasks"""
        if not item_ids:
            return []

        manager = TaskManager(worker_id="controller", server_id=config.server_id)
        created_ids = await manager.create_listing_tasks(item_ids)
        logger.info(f"Создано задач: {len(created_ids)}/{len(item_ids)}")
        return created_ids

    async def ensure_workers(self, expected_items: int) -> None:
        """@alg: ebay-photo-parser/ebay-controller-deploy"""
        if expected_items <= 0:
            return

        servers = load_servers_config(str(self.servers_yaml_path))
        server_ids = [f"server-{server.host}" for server in servers]
        expected_workers = sum(server.workers_count for server in servers)

        if await self._workers_running(server_ids, expected_workers):
            logger.info("Воркеры уже запущены, пропуск развертывания")
            return

        logger.info("Воркеры не обнаружены, запуск развертывания")
        deployer = Deployer(
            servers=servers,
            database_url=config.database_url,
            local_container_path=str(self.container_path) + "/",
        )
        results = await deployer.deploy_to_servers()
        success_workers = sum(r.workers for r in results if r.success)
        if success_workers <= 0:
            raise RuntimeError("Развертывание не удалось: ни один сервер не развернут")

        logger.info("Ожидание готовности воркеров")
        started_at = datetime.now(timezone.utc)
        ready = await wait_workers_ready(
            expected_count=success_workers,
            server_ids=server_ids,
            timeout=60,
            started_at=started_at,
        )
        if not ready:
            raise RuntimeError("Воркеры не стали готовы в течение таймаута")

    async def wait_completion(self, item_ids: List[str]) -> None:
        """@alg: ebay-photo-parser/ebay-controller-wait-completion"""
        if not item_ids:
            return

        pending: Set[str] = set(item_ids)
        total = len(item_ids)
        poll_interval = config.poll_interval
        progress_timeout = config.progress_timeout

        start_time = time.time()
        last_progress_time = time.time()
        last_done_count = 0

        while pending:
            rows = await Database.fetch(db_queries.TASK_STATUS_BATCH, list(pending))
            status_map = {row["item_id"]: row for row in rows} if rows else {}

            for item_id in list(pending):
                row = status_map.get(item_id)
                if not row:
                    continue
                status = row.get("status")
                if status and status not in ACTIVE_STATUSES:
                    pending.discard(item_id)

            done_count = total - len(pending)
            if done_count > last_done_count:
                last_done_count = done_count
                last_progress_time = time.time()
            else:
                inactive_seconds = time.time() - last_progress_time
                if inactive_seconds >= progress_timeout:
                    timed_out_ids = list(pending)
                    updated_count = await self._mark_tasks_timeout(timed_out_ids)
                    logger.warning(
                        f"Нет прогресса {inactive_seconds:.0f}с, остановка ожидания "
                        f"(ожидают={len(pending)}, timeout_updated={updated_count})"
                    )
                    break

            elapsed = time.time() - start_time
            logger.info(
                f"Прогресс: {done_count}/{total} завершено, "
                f"{len(pending)} ожидают [{elapsed:.0f}с]"
            )

            if pending:
                await asyncio.sleep(poll_interval)

    async def collect_results(self, item_ids: List[str], original_order: List[str]) -> Dict[str, List[str]]:
        """@alg: ebay-photo-parser/ebay-controller-collect-results"""
        if not item_ids:
            return {"completed": [], "blocked": [], "deleted": [], "timeout": []}

        rows = await Database.fetch(db_queries.TASK_STATUS_BATCH, item_ids)
        result_by_item: Dict[str, Optional[str]] = {}
        for row in rows:
            status = row.get("status")
            result = row.get("result") or status
            result_by_item[row["item_id"]] = result

        completed = {item_id for item_id, result in result_by_item.items() if result == "completed"}
        blocked = {item_id for item_id, result in result_by_item.items() if result in FINAL_BLOCKED}
        deleted = {item_id for item_id, result in result_by_item.items() if result in FINAL_DELETED}
        timeout = {item_id for item_id, result in result_by_item.items() if result in FINAL_TIMEOUT}
        timeout.update(
            item_id for item_id, result in result_by_item.items()
            if result in ACTIVE_STATUSES
        )
        missing = set(item_ids) - set(result_by_item)
        timeout.update(missing)

        summary_rows = await Database.fetch(db_queries.TASK_RESULTS_SUMMARY, item_ids)
        if summary_rows:
            summary = {row["final_result"]: row["count"] for row in summary_rows}
            logger.info(f"Сводка результатов: {summary}")

        return {
            "completed": self._preserve_order(original_order, completed),
            "blocked": self._preserve_order(original_order, blocked),
            "deleted": self._preserve_order(original_order, deleted),
            "timeout": self._preserve_order(original_order, timeout),
        }

    def build_result(
        self,
        existing_photo_ids: List[str],
        completed_ids: List[str],
        blocked_item_ids: List[str],
        deleted_item_ids: List[str],
        timeout_item_ids: List[str],
    ) -> EbayPhotoResult:
        """@alg: ebay-photo-parser/ebay-controller-exit-results"""
        success_count = len(set(existing_photo_ids)) + len(set(completed_ids))
        error_count = len(set(blocked_item_ids)) + len(set(timeout_item_ids))

        logger.info(
            f"Итоги: успешно={success_count}, "
            f"ошибки={error_count}, "
            f"заблокировано={len(blocked_item_ids)}, "
            f"timeout={len(timeout_item_ids)}, "
            f"удалено={len(deleted_item_ids)}"
        )

        return EbayPhotoResult(
            success_count=success_count,
            error_count=error_count,
            blocked_item_ids=blocked_item_ids,
            deleted_item_ids=deleted_item_ids,
            timeout_item_ids=timeout_item_ids,
        )

    async def _workers_running(self, server_ids: List[str], expected_workers: int) -> bool:
        if expected_workers <= 0:
            return False

        lookback_minutes = max(1, int(getattr(config, "workers_running_lookback_minutes", 60)))
        window_start = datetime.now(timezone.utc) - timedelta(minutes=lookback_minutes)
        try:
            rows = await Database.fetch(db_queries.WORKER_RUNNING_COUNT, server_ids, window_start)
        except Exception as e:
            logger.warning(f"EbayPhotoController: worker check failed: {e}")
            return False

        current = sum(row["workers"] for row in rows) if rows else 0
        logger.info(
            f"Воркеры обнаружены: {current}/{expected_workers} "
            f"(lookback={lookback_minutes}m)"
        )
        return current >= expected_workers

    async def _fetch_active_tasks(self, item_ids: List[str]) -> List[str]:
        if not item_ids:
            return []
        rows = await Database.fetch(db_queries.TASK_STATUS_BATCH, item_ids)
        active = [
            row["item_id"] for row in rows
            if row.get("status") in ACTIVE_STATUSES
        ]
        return active

    async def _mark_tasks_timeout(self, item_ids: List[str]) -> int:
        if not item_ids:
            return 0
        try:
            result = await Database.execute(db_queries.LISTING_MARK_TIMEOUT, item_ids)
            return int(result.split()[-1]) if result else 0
        except Exception as e:
            logger.error(f"Не удалось пометить задачи timeout: {e}")
            return 0

    @staticmethod
    def _normalize_item_ids(item_ids: List[str]) -> List[str]:
        unique: List[str] = []
        seen: Set[str] = set()
        for item_id in item_ids:
            if not item_id:
                continue
            normalized = item_id.strip()
            if not normalized or normalized in seen:
                continue
            seen.add(normalized)
            unique.append(normalized)
        return unique

    @staticmethod
    def _preserve_order(order: List[str], subset: Set[str]) -> List[str]:
        return [item_id for item_id in order if item_id in subset]
