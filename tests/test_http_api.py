from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from memory_lab.http_api import MemoryAPIServer, create_server


@pytest.fixture
def api_server(tmp_path: Path) -> Iterator[tuple[MemoryAPIServer, str]]:
    server = create_server(tmp_path / "runtime", "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    try:
        yield server, f"http://{host}:{port}"
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def call_api(
    base_url: str,
    path: str,
    *,
    method: str = "GET",
    body: dict[str, object] | None = None,
    tenant_id: str = "tenant_a",
) -> tuple[int, dict[str, object]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = Request(
        f"{base_url}{path}",
        data=data,
        method=method,
        headers={
            "Content-Type": "application/json",
            "X-Tenant-ID": tenant_id,
            "X-Principal-ID": "user_shared",
        },
    )
    try:
        with urlopen(request, timeout=5) as response:  # noqa: S310 - local test server
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.load(exc)


def test_http_api_write_worker_read_and_tenant_isolation(
    api_server: tuple[MemoryAPIServer, str],
) -> None:
    _, base_url = api_server
    status, health = call_api(base_url, "/health")
    assert status == 200
    assert health["status"] == "ok"

    messages = [
        "以后给我讲技术方案时，先讲总体架构，再展开字段和代码。",
        "这个验证项目使用 Markdown 保存运行数据。",
        "当前任务需要观察工作记忆和长期记忆。",
    ]
    for index, content in enumerate(messages):
        status, payload = call_api(
            base_url,
            "/api/write",
            method="POST",
            body={
                "type": "event",
                "workspace_id": "workspace_shared",
                "task_id": "task_shared",
                "content": content,
                "idempotency_key": f"event-{index}",
            },
        )
        assert status == 200
        assert payload["result"]["status"] in {"created", "scheduled"}

    status, worker = call_api(
        base_url, "/api/worker", method="POST", body={"max_jobs": 20}
    )
    assert status == 200
    assert worker["completed_job_ids"]
    assert worker["stats"]["evidence"] == 3

    status, read = call_api(
        base_url,
        "/api/read",
        method="POST",
        body={
            "mode": "context",
            "workspace_id": "workspace_shared",
            "task_id": "task_shared",
            "token_budget": 1200,
            "top_k": 10,
        },
    )
    assert status == 200
    package = read["result"]["context_package"]
    assert package["working_memory"]["message_count"] == 3
    assert package["task_checkpoint"]["task_id"] == "task_shared"
    assert package["preferences"][0]["memory_type"] == "PREFERENCE"

    _, other_tenant_stats = call_api(base_url, "/api/stats", tenant_id="tenant_b")
    assert other_tenant_stats["events"] == 0
    assert other_tenant_stats["active_long_term"] == 0


def test_http_api_rejects_body_tenant_id(
    api_server: tuple[MemoryAPIServer, str],
) -> None:
    _, base_url = api_server
    status, payload = call_api(
        base_url,
        "/api/write",
        method="POST",
        body={
            "tenant_id": "tenant_b",
            "workspace_id": "workspace_shared",
            "content": "must be rejected",
        },
    )
    assert status == 400
    assert payload["error"] == "invalid_request"
