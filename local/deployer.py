"""
Deployer for eBay photo workers: SSH deploy with rsync and docker compose.
"""
from __future__ import annotations

import asyncio
import time
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import wraps
from pathlib import Path
from typing import Optional, Callable, TypeVar
import logging

import yaml
from pydantic import BaseModel, Field, ValidationError as PydanticValidationError, field_validator

from ..container.app.parser_ebay.config import config
from ..container.app.parser_ebay.database.connection import Database
from ..container.app.parser_ebay.database import queries as db_queries

logger = logging.getLogger(__name__)


class ConfigError(Exception):
    """Ошибка конфигурации servers.yaml."""


def check_sshpass() -> None:
    """Проверка наличия sshpass в системе."""
    if not shutil.which("sshpass"):
        raise RuntimeError(
            "sshpass not found. Install it:\n"
            "  macOS: brew install hudochenkov/sshpass/sshpass\n"
            "  Ubuntu: apt-get install sshpass\n"
            "  RHEL: yum install sshpass"
        )


MAX_SSH_RETRIES = 3
RETRY_DELAY_SECONDS = 5

T = TypeVar("T")


def with_retry(
    max_retries: int = MAX_SSH_RETRIES,
    delay: float = RETRY_DELAY_SECONDS,
    exceptions: tuple = (RuntimeError, OSError, ConnectionError),
):
    """Retry wrapper for SSH/rsync operations."""

    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @wraps(func)
        async def wrapper(*args, **kwargs) -> T:
            last_error = None
            for attempt in range(1, max_retries + 1):
                try:
                    return await func(*args, **kwargs)
                except exceptions as e:
                    last_error = e
                    if attempt < max_retries:
                        logger.warning(
                            f"Retry {attempt}/{max_retries} for {func.__name__}: error={e}, delay={delay}"
                        )
                        await asyncio.sleep(delay)
                    else:
                        logger.error(
                            f"All {max_retries} retries failed for {func.__name__}: error={e}"
                        )
            raise last_error

        return wrapper

    return decorator


class ServerConfigModel(BaseModel):
    host: str = Field(..., min_length=1, description="IP адрес или hostname сервера")
    user: str = Field(default="root", description="SSH пользователь")
    password: str = Field(..., min_length=1, description="SSH пароль")
    workers_count: int = Field(default=10, ge=1, description="Количество воркеров")

    @field_validator("host")
    @classmethod
    def validate_host(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("host is required")
        return v.strip()

    @field_validator("workers_count")
    @classmethod
    def validate_workers_count(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("workers_count must be positive")
        return v


@dataclass
class ServerConfig:
    host: str
    user: str
    password: str
    workers_count: int = 10

    @classmethod
    def from_model(cls, model: ServerConfigModel) -> "ServerConfig":
        return cls(
            host=model.host,
            user=model.user,
            password=model.password,
            workers_count=model.workers_count,
        )


@dataclass
class DeployResult:
    server: str
    success: bool
    workers: int = 0
    error: Optional[str] = None


def load_servers_config(yaml_path: str) -> list[ServerConfig]:
    """@alg: ebay-photo-parser/ebay-deployer-load-config"""
    path = Path(yaml_path)
    if not path.exists():
        raise ConfigError(f"servers.yaml not found: {path}")

    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML: {e}")

    if not data or "servers" not in data:
        raise ConfigError("servers.yaml must contain 'servers' key")

    servers: list[ServerConfig] = []
    for i, server_data in enumerate(data["servers"]):
        try:
            model = ServerConfigModel(**server_data)
            servers.append(ServerConfig.from_model(model))
        except PydanticValidationError as e:
            errors = e.errors()
            field = errors[0]["loc"][0] if errors else "unknown"
            msg = errors[0]["msg"] if errors else str(e)
            raise ConfigError(f"Server {i + 1} validation error: {field} - {msg}")

    logger.info(f"Servers loaded from YAML: count={len(servers)}")
    return servers


class Deployer:
    """@alg: ebay-photo-parser/ebay-deployer-deploy-servers"""

    def __init__(
        self,
        servers: list[ServerConfig],
        database_url: str,
        local_container_path: str = "container/",
        remote_path: str = "/root/ebay-parser",
        log_callback: Optional[Callable[[str], None]] = None,
        batch_id: Optional[str] = None,
    ):
        self.servers = servers
        self.database_url = database_url
        self.local_container_path = local_container_path
        self.remote_path = remote_path
        self.log_callback = log_callback
        self.batch_id = batch_id or config.batch_id

    def _log(self, message: str, source: str = "EBAY"):
        if self.log_callback:
            timestamp = datetime.now().strftime("%H:%M:%S")
            self.log_callback(f"[{timestamp}] [{source}] {message}")
        else:
            logger.info(message)

    async def deploy_to_servers(self) -> list[DeployResult]:
        check_sshpass()
        logger.info(f"Starting parallel deploy: servers_count={len(self.servers)}")

        tasks = [self._deploy_single(server) for server in self.servers]
        results = await asyncio.gather(*tasks, return_exceptions=False)

        success_count = sum(1 for r in results if r.success)
        logger.info(
            f"Deploy completed: total={len(results)}, "
            f"success={success_count}, failed={len(results) - success_count}"
        )
        return results

    async def _deploy_single(self, server: ServerConfig) -> DeployResult:
        prefix = f"[{server.host}]"
        logger.info(f"{prefix} Starting deploy (workers={server.workers_count})")
        try:
            self._log(f"Deploy → {server.host}: rsync...")
            await self._copy_container(server)
            logger.info(f"{prefix} Files copied via rsync")

            await self._generate_env(server)
            logger.info(f"{prefix} Environment file generated")

            self._log(f"Deploy → {server.host}: docker build...")
            await self._docker_compose_build(server)
            logger.info(f"{prefix} Docker image built")

            await self._docker_compose_up(server)
            self._log(f"Deploy → {server.host}: started ({server.workers_count} workers)")

            return DeployResult(
                server=server.host,
                success=True,
                workers=server.workers_count,
            )
        except Exception as e:
            self._log(f"Deploy → {server.host}: FAILED - {e}", "ERROR")
            logger.error(f"{prefix} Deploy failed: error={e}")
            return DeployResult(
                server=server.host,
                success=False,
                error=str(e),
            )

    async def stop_all_servers(self):
        tasks = [self._stop_server(server) for server in self.servers]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _stop_server(self, server: ServerConfig):
        try:
            await self._ssh_exec(
                server,
                f"cd {self.remote_path} && docker compose down",
            )
            logger.info(f"Server stopped: host={server.host}")
        except Exception as e:
            logger.error(f"Failed to stop server: host={server.host}, error={e}")

    async def _copy_container(self, server: ServerConfig):
        destination = f"{server.user}@{server.host}:{self.remote_path}"
        cmd = [
            "sshpass", "-p", server.password,
            "rsync", "-avz", "--delete",
            "-e", "ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ServerAliveInterval=30",
            self.local_container_path,
            destination,
        ]
        await self._run_subprocess(cmd, "rsync")

    async def _generate_env(self, server: ServerConfig):
        server_id = f"server-{server.host}"
        env_content = (
            f"DATABASE_URL={self.database_url}\n"
            f"WORKERS_COUNT={server.workers_count}\n"
            f"SERVER_ID={server_id}\n"
            f"BATCH_ID={self.batch_id}\n"
            f"HEADLESS_MODE=virtual\n"
            f"LOKI_LOG_DIR=/app/logs\n"
        )
        remote_env_path = f"{self.remote_path}/.env"
        await self._ssh_exec(
            server,
            f"cat > {remote_env_path} << 'EOF'\n{env_content}EOF",
        )

    async def _docker_compose_build(self, server: ServerConfig):
        cmd = [
            "sshpass", "-p", server.password,
            "ssh",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "ServerAliveInterval=30",
            "-o", "ServerAliveCountMax=10",
            f"{server.user}@{server.host}",
            f"cd {self.remote_path} && docker compose build -q 2>&1",
        ]
        await self._run_subprocess_with_streaming(cmd, "docker build", server.host)

    async def _docker_compose_up(self, server: ServerConfig):
        await self._ssh_exec(
            server,
            f"cd {self.remote_path} && docker compose up -d",
        )

    async def _ssh_exec(self, server: ServerConfig, command: str) -> str:
        cmd = [
            "sshpass", "-p", server.password,
            "ssh",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "ServerAliveInterval=30",
            "-o", "ServerAliveCountMax=10",
            f"{server.user}@{server.host}",
            command,
        ]
        return await self._run_subprocess(cmd, "ssh")

    @with_retry(max_retries=MAX_SSH_RETRIES, delay=RETRY_DELAY_SECONDS)
    async def _run_subprocess(self, cmd: list[str], name: str) -> str:
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode != 0:
            error_msg = stderr.decode() if stderr else f"{name} failed"
            raise RuntimeError(f"{name} failed: {error_msg}")
        return stdout.decode() if stdout else ""

    async def _run_subprocess_with_streaming(
        self,
        cmd: list[str],
        name: str,
        server_host: str,
    ) -> str:
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )

        output_lines = []
        async for line in process.stdout:
            decoded = line.decode().strip()
            output_lines.append(decoded)
            if decoded.startswith("Step ") or decoded.startswith("#"):
                short_line = decoded[:60] + "..." if len(decoded) > 60 else decoded
                self._log(f"  {server_host}: {short_line}", "BUILD")
            elif "Successfully built" in decoded or "Successfully tagged" in decoded:
                self._log(f"  {server_host}: {decoded}", "BUILD")
            elif "error" in decoded.lower() and "error:" in decoded.lower():
                self._log(f"  {server_host}: {decoded}", "ERROR")

        await process.wait()

        if process.returncode != 0:
            last_lines = "\n".join(output_lines[-10:])
            raise RuntimeError(f"{name} failed (exit {process.returncode}):\n{last_lines}")

        return "\n".join(output_lines)


async def wait_workers_ready(
    expected_count: int,
    server_ids: list[str],
    timeout: int = 60,
    poll_interval: int = 5,
    started_at: Optional[datetime] = None,
) -> bool:
    """@alg: ebay-photo-parser/ebay-deployer-wait-ready"""
    if expected_count <= 0:
        return False

    started_at = started_at or datetime.now(timezone.utc)
    deadline = time.time() + timeout

    while time.time() < deadline:
        rows = await Database.fetch(db_queries.WORKER_START_COUNT, server_ids, started_at)
        total = sum(row["workers"] for row in rows) if rows else 0
        logger.info(f"Workers ready check: {total}/{expected_count}")
        if total >= expected_count:
            return True
        await asyncio.sleep(poll_interval)

    return False
