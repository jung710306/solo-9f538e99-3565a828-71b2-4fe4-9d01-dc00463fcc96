"""进程级端到端：模拟时钟持久化、HTTP 推进失败 500、复用同一 SQLite 卷重启。

与 test_e2e.py 的区别：这里会真正终止并重启 uvicorn 进程，
验证 Docker Compose 用命名卷复用 /data 重启时的状态恢复。
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
HTTP = "http://127.0.0.1:9103"
DB_NAME = "restart.db"


def _wait_healthy(base: str, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(base + "/health", timeout=1).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"{base} 未在 {timeout}s 内就绪")


@pytest.fixture
def server(tmp_path):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    extra_paths = [p for p in sys.path if p and p not in ("", ".")]
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT), *extra_paths])
    env.update({
        "SERVER_ID": "A",
        "PEER_API": "http://127.0.0.1:19999",  # 单机测试，对端不可达也不影响本端逻辑
        "UDP_PORT": "16767",
        "DB_PATH": str(data_dir / DB_NAME),
        "LEASE_TTL": "120",
        "SERVER_IP": "10.0.0.1",
    })
    log_f = open(log_dir / "server.log", "w")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", "9103"],
        cwd=ROOT, env=env, stdout=log_f, stderr=subprocess.STDOUT, text=True,
    )
    try:
        _wait_healthy(HTTP)
        yield data_dir
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        log_f.close()


def _restart(tmp_path: Path) -> subprocess.Popen:
    data_dir = tmp_path / "data"
    log_f = open(tmp_path / "logs" / "server-restart.log", "w")
    extra_paths = [p for p in sys.path if p and p not in ("", ".")]
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT), *extra_paths])
    env.update({
        "SERVER_ID": "A",
        "PEER_API": "http://127.0.0.1:19999",
        "UDP_PORT": "16768",  # 重启后换 UDP 端口，避免上一进程端口残留
        "DB_PATH": str(data_dir / DB_NAME),
        "LEASE_TTL": "120",
        "SERVER_IP": "10.0.0.1",
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", "9103"],
        cwd=ROOT, env=env, stdout=log_f, stderr=subprocess.STDOUT, text=True,
    )
    _wait_healthy(HTTP)
    return proc


def _post(path, payload=None):
    return httpx.post(HTTP + path, json=payload or {}, timeout=5)


def _get(path):
    return httpx.get(HTTP + path, timeout=5).json()


def test_01_advance_persist_failure_returns_500_and_keeps_serving(server, tmp_path):
    # 先做一次成功推进，建立持久化基线
    r = _post("/control/advance", {"seconds": 30})
    assert r.status_code == 200 and r.json()["sim_now"] == 1_000_030

    # 注入 SQLite 卷写入故障（已打开的连接无法靠 chmod 制造写失败，故用平台内置注入开关）
    assert _post("/control/fault-injection", {"fail_writes": True}).status_code == 200
    try:
        bad = _post("/control/advance", {"seconds": 120})
        assert bad.status_code == 500  # 接口报错
        # 仍按上一次成功推进的时刻服务
        assert _get("/health")["sim_now"] == 1_000_030
        r = _post("/dhcp/discover", {"mac": "02:00:00:70:00:01"})
        assert r.status_code == 500  # 卷写故障下租约同样无法落库
        assert _get("/health")["sim_now"] == 1_000_030  # 时刻依旧未被污染
    finally:
        assert _post("/control/fault-injection", {"fail_writes": False}).status_code == 200

    # 故障解除后推进与领址恢复正常，且在持久化的时刻上继续累加
    r = _post("/control/advance", {"seconds": 10})
    assert r.status_code == 200 and r.json()["sim_now"] == 1_000_040
    r = _post("/dhcp/discover", {"mac": "02:00:00:70:00:02"})
    assert r.status_code == 200 and r.json()["ok"]
    assert r.json()["expires_at"] == 1_000_160  # 1_000_040 + TTL 120


def test_02_restart_with_same_volume_restores_clock_and_lease_view(server, tmp_path):
    # 领址 + 推进到租约过期
    r = _post("/dhcp/discover", {"mac": "02:00:00:71:00:01"})
    assert r.status_code == 200
    ip, expires = r.json()["ip"], r.json()["expires_at"]
    _post("/control/advance", {"seconds": 200})
    before = _get("/status")
    assert before["sim_now"] == 1_000_200
    assert ip in before["available"]  # 过期后地址已回到可发集合
    lease_before = next(l for l in before["leases"] if l["mac"] == "02:00:00:71:00:01")
    assert lease_before["active"] is False
    assert lease_before["remaining"] == 0

    # 重启进程，复用同一个 db 文件（等价于复用同一 Docker 命名卷）
    proc = _restart(tmp_path)
    try:
        after = _get("/status")
        assert after["sim_now"] == before["sim_now"]            # 时刻一致
        assert after["available"] == before["available"]        # 可发地址一致
        lease_after = next(l for l in after["leases"] if l["mac"] == "02:00:00:71:00:01")
        assert lease_after["expires_at"] == expires
        assert lease_after["remaining"] == lease_before["remaining"]
        assert lease_after["active"] is False                   # 过期租约不会重新占回地址
        # 重启后再推进仍然有效，且是在恢复的时刻上累加
        r = _post("/control/advance", {"seconds": 10})
        assert r.status_code == 200 and r.json()["sim_now"] == 1_000_210
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
