"""Small standard-library HTTP adapter for the browser demo.

The local lab deliberately keeps its persistence and scheduling adapters
dependency-free. This module exposes the same ``MemoryService`` through a
small JSON API so ``front/`` can demonstrate the flow without Docker or a
database server.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlparse

from pydantic import ValidationError

from memory_lab.domain import (
    ConsolidateWriteRequest,
    EventWriteRequest,
    GCRequest,
    ReadRequest,
    TenantContext,
    new_id,
)
from memory_lab.services.memory_service import MemoryService
from memory_lab.storage.markdown_store import MarkdownStore


class DevelopmentTenantResolver:
    """Create a local, explicit TenantContext from development headers."""

    def resolve(self, headers: Mapping[str, str]) -> TenantContext:
        tenant_id = headers.get("X-Tenant-ID", "tenant_demo").strip()
        principal_id = headers.get("X-Principal-ID", "user_demo").strip()
        trace_id = headers.get("X-Trace-ID", "").strip() or new_id(
            "trace", tenant_id, principal_id
        )
        return TenantContext(
            tenant_id=tenant_id,
            principal_id=principal_id,
            auth_source="development-header",
            trace_id=trace_id,
        )


class MemoryAPIHandler(BaseHTTPRequestHandler):
    """JSON API handler backed by one in-process MemoryService instance."""

    server_version = "AgentMemoryLabHTTP/0.1"
    max_body_bytes = 1_000_000

    @property
    def memory_service(self) -> MemoryService:
        return cast(MemoryService, self.server.memory_service)

    @property
    def tenant_resolver(self) -> DevelopmentTenantResolver:
        return cast(DevelopmentTenantResolver, self.server.tenant_resolver)

    def log_message(self, format: str, *args: object) -> None:
        sys.stderr.write("[memory-lab-api] " + (format % args) + "\n")

    def end_headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header(
            "Access-Control-Allow-Headers",
            "Content-Type, X-Tenant-ID, X-Principal-ID, X-Trace-ID",
        )
        super().end_headers()

    def do_OPTIONS(self) -> None:  # noqa: N802 - stdlib handler API
        self.send_response(204)
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802 - stdlib handler API
        path = urlparse(self.path).path
        try:
            if path == "/health":
                self._send_json(200, {"status": "ok", "service": "agent-memory-lab"})
                return
            if path == "/ready":
                self._send_json(
                    200,
                    {
                        "status": "ready",
                        "service": "agent-memory-lab",
                        "storage": "markdown",
                    },
                )
                return
            if path == "/api/stats":
                ctx = self.tenant_resolver.resolve(self.headers)
                self._send_json(200, self.memory_service.store.stats(ctx))
                return
            self._send_json(404, {"error": "not_found"})
        except ValidationError as exc:
            self._send_error(400, "invalid_tenant_context", str(exc))
        except Exception as exc:  # noqa: BLE001 - API boundary must not leak errors
            self._log_exception(exc)
            self._send_error(500, "internal_error", "request failed")

    def do_POST(self) -> None:  # noqa: N802 - stdlib handler API
        path = urlparse(self.path).path
        try:
            payload = self._read_json()
            self._reject_body_tenant(payload)
            ctx = self.tenant_resolver.resolve(self.headers)

            if path == "/api/write":
                result = self.memory_service.write(ctx, EventWriteRequest(**payload))
                self._send_json(200, {"result": result.model_dump(mode="json")})
                return
            if path == "/api/consolidate":
                result = self.memory_service.write(
                    ctx, ConsolidateWriteRequest(**payload)
                )
                self._send_json(200, {"result": result.model_dump(mode="json")})
                return
            if path == "/api/read":
                result = self.memory_service.read(ctx, ReadRequest(**payload))
                self._send_json(
                    200,
                    {
                        "result": result.model_dump(mode="json"),
                        "stats": self.memory_service.store.stats(ctx),
                    },
                )
                return
            if path == "/api/gc":
                result = self.memory_service.gc(ctx, GCRequest(**payload))
                self._send_json(
                    200,
                    {
                        "result": result.model_dump(mode="json"),
                        "stats": self.memory_service.store.stats(ctx),
                    },
                )
                return
            if path == "/api/worker":
                completed = self._run_worker(ctx, payload)
                self._send_json(
                    200,
                    {
                        "completed_job_ids": completed,
                        "stats": self.memory_service.store.stats(ctx),
                    },
                )
                return
            self._send_json(404, {"error": "not_found"})
        except (ValidationError, ValueError, json.JSONDecodeError) as exc:
            self._send_error(400, "invalid_request", str(exc))
        except Exception as exc:  # noqa: BLE001 - API boundary must not leak errors
            self._log_exception(exc)
            self._send_error(500, "internal_error", "request failed")

    def _run_worker(self, ctx: TenantContext, payload: dict[str, Any]) -> list[str]:
        max_jobs = payload.get("max_jobs", 20)
        if not isinstance(max_jobs, int) or not 1 <= max_jobs <= 100:
            raise ValueError("max_jobs must be an integer between 1 and 100")
        completed: list[str] = []
        for _ in range(100):
            batch = self.memory_service.dispatcher.run_once(
                ctx, max_jobs=max_jobs
            )
            completed.extend(batch)
            if not batch:
                break
        return completed

    def _read_json(self) -> dict[str, Any]:
        content_length = int(self.headers.get("Content-Length", "0"))
        if content_length > self.max_body_bytes:
            raise ValueError("request body is too large")
        body = self.rfile.read(content_length) if content_length else b"{}"
        value = json.loads(body.decode("utf-8"))
        if not isinstance(value, dict):
            raise ValueError("request body must be a JSON object")
        return value

    @staticmethod
    def _reject_body_tenant(payload: dict[str, Any]) -> None:
        if "tenant_id" in payload:
            raise ValueError("tenant_id must be supplied by the server context")

    def _send_json(self, status: int, payload: object) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def _send_error(self, status: int, code: str, detail: str) -> None:
        self._send_json(status, {"error": code, "detail": detail})

    @staticmethod
    def _log_exception(exc: Exception) -> None:
        sys.stderr.write(f"[memory-lab-api] {type(exc).__name__}: {exc}\n")


class MemoryAPIServer(ThreadingHTTPServer):
    """Typed container for the service and development resolver."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        service: MemoryService,
        resolver: DevelopmentTenantResolver | None = None,
    ) -> None:
        super().__init__(address, MemoryAPIHandler)
        self.memory_service = service
        self.tenant_resolver = resolver or DevelopmentTenantResolver()


def create_server(root: Path, host: str, port: int) -> MemoryAPIServer:
    return MemoryAPIServer(
        (host, port),
        MemoryService(MarkdownStore(root)),
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the local Agent Memory JSON API")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8780)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(os.environ.get("MEMORY_LAB_ROOT", "runtime")),
        help="Markdown runtime directory (default: runtime)",
    )
    args = parser.parse_args(argv)
    server = create_server(args.root, args.host, args.port)
    print(
        f"Agent Memory Lab API listening on http://{args.host}:{args.port} "
        f"(runtime: {args.root})"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping Agent Memory Lab API")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
