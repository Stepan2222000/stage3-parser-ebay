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
DEFAULT_CONTAINER_PATH = Path(__file__).parent.parent / "container"

ACTIVE_STATUSES = {"pending", "in_progress"}
FINAL_BLOCKED = {"failed", "photo_blocked", "no_images"}
FINAL_DELETED = {"item_deleted", "not_found"}


@dataclass
class EbayPhotoRequest:
    item_ids: List[str]


@dataclass
class EbayPhotoResult:
    success_count: int
    error_count: int
    blocked_item_ids: List[str] = field(default_factory=list)
    deleted_item_ids: List[str] = field(default_factory=list)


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
    ):
        self.servers_yaml_path = Path(servers_yaml_path) if servers_yaml_path else DEFAULT_SERVERS_YAML
        self.container_path = Path(container_path) if container_path else DEFAULT_CONTAINER_PATH

    async def start(self, request: EbayPhotoRequest) -> EbayPhotoResult:
        """@alg: ebay-photo-parser/ebay-controller-start"""
        item_ids = self._normalize_item_ids(request.item_ids)
        if not item_ids:
            logger.info("EbayPhotoController: empty item_ids, nothing to do")
            return EbayPhotoResult(success_count=0, error_count=0)

        logger.info(f"EbayPhotoController: received {len(item_ids)} item_ids")

        filter_result = await self.filter_existing(item_ids)

        if len(filter_result.existing_photo_ids) == len(item_ids):
            logger.info("EbayPhotoController: all photos already exist, skipping tasks")
            return EbayPhotoResult(
                success_count=len(item_ids),
                error_count=0,
                blocked_item_ids=[],
                deleted_item_ids=[],
            )

        created_ids = await self.create_tasks(filter_result.missing_item_ids)
        item_ids_to_wait = set(filter_result.active_task_ids) | set(created_ids)

        if filter_result.missing_item_ids and len(created_ids) < len(filter_result.missing_item_ids):
            # Re-check for tasks that appeared between filter and create
            extra_active = await self._fetch_active_tasks(filter_result.missing_item_ids)
            item_ids_to_wait.update(extra_active)

        if not item_ids_to_wait:
            logger.info("EbayPhotoController: no tasks to wait for, returning existing photos only")
            return EbayPhotoResult(
                success_count=len(filter_result.existing_photo_ids),
                error_count=0,
                blocked_item_ids=[],
                deleted_item_ids=[],
            )

        await self.ensure_workers(expected_items=len(item_ids_to_wait))

        await self.wait_completion(list(item_ids_to_wait))

        collected = await self.collect_results(list(item_ids_to_wait), original_order=item_ids)

        return self.build_result(
            existing_photo_ids=filter_result.existing_photo_ids,
            completed_ids=collected["completed"],
            blocked_item_ids=collected["blocked"],
            deleted_item_ids=collected["deleted"],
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
            logger.error(f"EbayPhotoController: DB check failed: {e}")
            raise

        missing_item_ids = [
            item_id for item_id in unique_ids
            if item_id not in existing_photo_ids and item_id not in active_task_ids
        ]

        logger.info(
            "EbayPhotoController: filter_existing "
            f"total={len(unique_ids)} "
            f"existing_photos={len(existing_photo_ids)} "
            f"active_tasks={len(active_task_ids)} "
            f"missing={len(missing_item_ids)}"
        )

        return FilterResult(
            missing_item_ids=missing_item_ids,
            existing_photo_ids=self._preserve_order(unique_ids, existing_photo_ids),
            active_task_ids=self._preserve_order(unique_ids, active_task_ids),
        )

    async def create_tasks(self, item_ids: List[str]) -> List[str]:
        """@alg: ebay-photo-parser/ebay-controller-create-tasks"""
        if not item_ids:
            return []

        manager = TaskManager(worker_id="controller", server_id=config.server_id)
        created_ids = await manager.create_listing_tasks(item_ids)
        logger.info(f"EbayPhotoController: created tasks {len(created_ids)}/{len(item_ids)}")
        return created_ids

    async def ensure_workers(self, expected_items: int) -> None:
        """@alg: ebay-photo-parser/ebay-controller-deploy"""
        if expected_items <= 0:
            return

        servers = load_servers_config(str(self.servers_yaml_path))
        server_ids = [f"server-{server.host}" for server in servers]
        expected_workers = sum(server.workers_count for server in servers)

        if await self._workers_running(server_ids, expected_workers):
            logger.info("EbayPhotoController: workers already running, skipping deploy")
            return

        logger.info("EbayPhotoController: workers not detected, starting deploy")
        deployer = Deployer(
            servers=servers,
            database_url=config.database_url,
            local_container_path=str(self.container_path) + "/",
        )
        results = await deployer.deploy_to_servers()
        success_workers = sum(r.workers for r in results if r.success)
        if success_workers <= 0:
            raise RuntimeError("Deployment failed: no servers deployed")

        started_at = datetime.now(timezone.utc)
        ready = await wait_workers_ready(
            expected_count=success_workers,
            server_ids=server_ids,
            timeout=60,
            started_at=started_at,
        )
        if not ready:
            raise RuntimeError("Workers did not become ready within timeout")

    async def wait_completion(self, item_ids: List[str]) -> None:
        """@alg: ebay-photo-parser/ebay-controller-wait-completion"""
        if not item_ids:
            return

        pending: Set[str] = set(item_ids)
        total = len(item_ids)
        poll_interval = config.poll_interval
        progress_timeout = config.progress_timeout

        logger.info(
            f"EbayPhotoController: waiting for {total} tasks "
            f"(poll_interval={poll_interval}s, progress_timeout={progress_timeout}s)"
        )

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
                    logger.warning(
                        "EbayPhotoController: no progress "
                        f"for {inactive_seconds:.0f}s, stopping wait "
                        f"(pending={len(pending)})"
                    )
                    break

            elapsed = time.time() - start_time
            logger.info(
                f"EbayPhotoController: progress {done_count}/{total} "
                f"(pending={len(pending)}) [{elapsed:.0f}s]"
            )

            if pending:
                await asyncio.sleep(poll_interval)

    async def collect_results(self, item_ids: List[str], original_order: List[str]) -> Dict[str, List[str]]:
        """@alg: ebay-photo-parser/ebay-controller-collect-results"""
        if not item_ids:
            return {"completed": [], "blocked": [], "deleted": []}

        rows = await Database.fetch(db_queries.TASK_STATUS_BATCH, item_ids)
        result_by_item: Dict[str, Optional[str]] = {}
        for row in rows:
            status = row.get("status")
            result = row.get("result") or status
            result_by_item[row["item_id"]] = result

        completed = {item_id for item_id, result in result_by_item.items() if result == "completed"}
        blocked = {item_id for item_id, result in result_by_item.items() if result in FINAL_BLOCKED}
        deleted = {item_id for item_id, result in result_by_item.items() if result in FINAL_DELETED}

        summary_rows = await Database.fetch(db_queries.TASK_RESULTS_SUMMARY, item_ids)
        if summary_rows:
            summary = {row["final_result"]: row["count"] for row in summary_rows}
            logger.info(f"EbayPhotoController: results summary {summary}")

        return {
            "completed": self._preserve_order(original_order, completed),
            "blocked": self._preserve_order(original_order, blocked),
            "deleted": self._preserve_order(original_order, deleted),
        }

    def build_result(
        self,
        existing_photo_ids: List[str],
        completed_ids: List[str],
        blocked_item_ids: List[str],
        deleted_item_ids: List[str],
    ) -> EbayPhotoResult:
        """@alg: ebay-photo-parser/ebay-controller-exit-results"""
        success_count = len(set(existing_photo_ids)) + len(set(completed_ids))
        error_count = len(blocked_item_ids)

        logger.info(
            "EbayPhotoController: result "
            f"success={success_count} "
            f"errors={error_count} "
            f"blocked={len(blocked_item_ids)} "
            f"deleted={len(deleted_item_ids)}"
        )

        return EbayPhotoResult(
            success_count=success_count,
            error_count=error_count,
            blocked_item_ids=blocked_item_ids,
            deleted_item_ids=deleted_item_ids,
        )

    async def _workers_running(self, server_ids: List[str], expected_workers: int) -> bool:
        window_start = datetime.now(timezone.utc) - timedelta(minutes=5)
        try:
            rows = await Database.fetch(db_queries.WORKER_START_COUNT, server_ids, window_start)
        except Exception as e:
            logger.warning(f"EbayPhotoController: worker check failed: {e}")
            return False

        current = sum(row["workers"] for row in rows) if rows else 0
        logger.info(f"EbayPhotoController: workers detected {current}/{expected_workers}")
        return current >= expected_workers and expected_workers > 0

    async def _fetch_active_tasks(self, item_ids: List[str]) -> List[str]:
        if not item_ids:
            return []
        rows = await Database.fetch(db_queries.TASK_STATUS_BATCH, item_ids)
        active = [
            row["item_id"] for row in rows
            if row.get("status") in ACTIVE_STATUSES
        ]
        return active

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
