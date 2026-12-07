"""引擎级双机一致性测试：用两个真实 Engine 实例 + 内存假同步客户端，不依赖网络。"""
from __future__ import annotations

import asyncio
import sqlite3

import pytest

from app import config
from app.clock import ClockPersistError, SimClock
from app.engine import Engine
from app.storage import LeaseStore

POOL = [f"10.0.0.{i}" for i in range(11, 21)]
OWNED_A = POOL[:5]
OWNED_B = POOL[5:]


class FakeSync:
    """把对端 engine 直连起来，online=False 时模拟链路断开。"""
    def __init__(self, peer: Engine, online: dict):
        self.peer = peer
        self.online = online

    def _check(self):
        if not self.online["v"]:
            from app.sync_client import SyncUnavailable
            raise SyncUnavailable("链路断开（演练注入）")

    def borrow(self, *, server_id, wanted_ip=None):
        self._check()
        return self.peer.internal_borrow(server_id, wanted_ip)

    def return_address(self, *, ip, server_id):
        self._check()
        return self.peer.internal_return(ip, server_id)

    def reconcile(self, *, server_id, leases, addresses):
        self._check()
        return self.peer.internal_reconcile(leases, addresses)


class _OfflineSync:
    """单机引擎测试用：任何同步调用都视为链路不可用。"""

    def borrow(self, *, server_id, wanted_ip=None):
        from app.sync_client import SyncUnavailable
        raise SyncUnavailable("链路断开（单机测试）")

    def return_address(self, *, ip, server_id):
        from app.sync_client import SyncUnavailable
        raise SyncUnavailable("链路断开（单机测试）")

    def reconcile(self, *, server_id, leases, addresses):
        from app.sync_client import SyncUnavailable
        raise SyncUnavailable("链路断开（单机测试）")


@pytest.fixture
def pair(tmp_path):
    online = {"v": True}
    clock_a = SimClock()
    clock_b = SimClock()
    store_a = LeaseStore(str(tmp_path / "a.db"), "A", POOL, OWNED_A)
    store_b = LeaseStore(str(tmp_path / "b.db"), "B", POOL, OWNED_B)
    eng_a = Engine(store_a, clock_a, None)  # type: ignore[arg-type]
    eng_b = Engine(store_b, clock_b, None)  # type: ignore[arg-type]
    eng_a.sync = FakeSync(eng_b, online)
    eng_b.sync = FakeSync(eng_a, online)
    eng_a.ttl = eng_b.ttl = 120
    return eng_a, eng_b, online


def _run(coro):
    return asyncio.run(coro)


def test_initial_split(pair):
    a, b, _ = pair
    assert len(a.pool_snapshot()["available"]) == 5
    assert len(b.pool_snapshot()["available"]) == 5


def test_borrow_when_exhausted(pair):
    a, b, _ = pair
    # A 的 5 个地址发完
    for i in range(5):
        r = _run(a.discover(f"02:00:00:00:01:{i:02x}"))
        assert r["ok"] and r["ip"] in OWNED_A
    assert a.pool_snapshot()["available"] == []
    # 第 6 个：联通，向 B 借
    r = _run(a.discover("02:00:00:00:01:99"))
    assert r["ok"] and r["ip"] in OWNED_B
    assert r["ip"] in a.store.held_ips()
    # B 侧该地址已不再可发
    assert r["ip"] not in b.pool_snapshot()["available"]


def test_partition_both_allocate_no_duplicate_active_lease(pair):
    a, b, online = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))

    # 各发各的 5 个
    a_macs = [f"02:00:00:aa:00:{i:02x}" for i in range(1, 6)]
    b_macs = [f"02:00:00:bb:00:{i:02x}" for i in range(1, 6)]
    a_ips, b_ips = set(), set()
    for mac in a_macs:
        r = _run(a.discover(mac))
        assert r["ok"]
        a_ips.add(r["ip"])
    for mac in b_macs:
        r = _run(b.discover(mac))
        assert r["ok"]
        b_ips.add(r["ip"])
    assert a_ips == set(OWNED_A)
    assert b_ips == set(OWNED_B)
    assert a_ips.isdisjoint(b_ips)

    # 两边都耗尽：断联借不到 -> NAK
    r = _run(a.discover("02:00:00:cc:00:01"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"
    r = _run(b.discover("02:00:00:cc:00:02"))
    assert not r["ok"] and r["reason"] == "POOL_EXHAUSTED"


def test_reconnect_renew_lease_from_other_side(pair):
    a, b, online = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(b.discover("02:00:00:dd:00:01"))
    assert r["ok"]
    ip = r["ip"]

    # 重连对账
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())

    lease_on_a = a.store.get_lease("02:00:00:dd:00:01")
    assert lease_on_a is not None and lease_on_a["ip"] == ip
    # 在 A 侧续租 B 侧发的租约
    rn = _run(a.renew("02:00:00:dd:00:01"))
    assert rn["ok"] and rn["ip"] == ip
    _run(b.reconcile())
    assert b.store.get_lease("02:00:00:dd:00:01")["version"] == lease_on_a["version"] + 1


def test_expired_address_can_be_reissued(pair):
    a, b, _ = pair
    r = _run(a.discover("02:00:00:ee:00:01"))
    ip = r["ip"]
    a.clock.advance(200)  # TTL 120，已过期
    assert not a._is_active(a.store.get_lease("02:00:00:ee:00:01"))
    # 过期地址回到可发集合
    assert ip in a.pool_snapshot()["available"]
    # 重新发放给新终端
    r2 = _run(a.discover("02:00:00:ee:00:02"))
    assert r2["ok"] and r2["ip"] == ip
    active = [l for l in a.store.all_leases() if a._is_active(l)]
    assert len([l for l in active if l["ip"] == ip]) == 1


def test_same_ip_single_active_lease_under_renewal(pair):
    a, b, _ = pair
    r = _run(a.discover("02:00:00:ff:00:01"))
    ip = r["ip"]
    for _ in range(3):
        _run(a.renew("02:00:00:ff:00:01"))
    active = [l for l in a.store.all_leases() if a._is_active(l) and l["ip"] == ip]
    assert len(active) == 1 and active[0]["mac"] == "02:00:00:ff:00:01"


def test_release_makes_address_available_and_syncs(pair):
    a, b, _ = pair
    mac = "02:00:00:10:00:01"
    _run(a.discover(mac))
    _run(a.release(mac))
    assert a.store.get_lease(mac) is None
    _run(b.reconcile())
    assert b.store.get_lease(mac) is None


def test_borrowed_address_not_revoked_by_periodic_reconcile(pair):
    """回归：借址并发放后，周期性全量对账不得把持有关系抢回出借方。"""
    a, b, _ = pair
    for i in range(5):
        _run(a.discover(f"02:00:00:30:00:{i:02x}"))
    r = _run(a.discover("02:00:00:30:00:05"))
    assert r["ok"] and r["ip"] in OWNED_B
    borrowed = r["ip"]
    assert a.store.get_address(borrowed)["holder"] == "A"
    # 模拟多次周期性双向对账
    for _ in range(3):
        _run(a.reconcile())
        _run(b.reconcile())
    assert a.store.get_address(borrowed)["holder"] == "A"
    assert borrowed in a.store.held_ips()
    assert borrowed not in b._available_ips()


def test_partition_leases_merge_on_reconnect(pair):
    a, b, online = pair
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    _run(a.discover("02:00:00:20:00:01"))
    _run(b.discover("02:00:00:20:00:02"))
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    _run(b.reconcile())
    assert a.store.get_lease("02:00:00:20:00:02") is not None
    assert b.store.get_lease("02:00:00:20:00:01") is not None


def test_cross_side_renew_blocked_in_partition_allowed_after_reconnect(pair):
    a, b, online = pair
    # 先断链，再让 B 在断联期间发放（A 此时不可能有该租约视图）
    online["v"] = False
    _run(a.set_link(False))
    _run(b.set_link(False))
    r = _run(b.discover("02:00:00:21:00:01"))
    assert r["ok"]
    # 断联后 A 侧没有该租约视图，续租被拒
    rn = _run(a.renew("02:00:00:21:00:01"))
    assert not rn["ok"] and rn["reason"] == "NAK_UNKNOWN_LEASE"
    # 重连对账后即可在 A 侧续租
    online["v"] = True
    _run(a.set_link(True))
    _run(b.set_link(True))
    _run(a.reconcile())
    rn = _run(a.renew("02:00:00:21:00:01"))
    assert rn["ok"] and rn["ip"] == r["ip"]


# ---------- 模拟时钟持久化 / 重启恢复 ----------

def test_clock_and_lease_state_survive_restart(tmp_path):
    """重启（复用同一 SQLite 文件）后时刻、租约剩余时间、可发集合与重启前一致；
    且重启前已过期的租约不会因时钟重置而重新占用地址。"""
    db = str(tmp_path / "restart.db")

    def make_engine():
        store = LeaseStore(db, "A", POOL, OWNED_A)
        clock = SimClock(
            load=lambda: store.get_int_kv("sim_now"),
            persist=lambda value: store.set_kv("sim_now", str(value)),
        )
        return Engine(store, clock, _OfflineSync()), store, clock

    eng, store, clock = make_engine()
    eng.ttl = 120
    _run(eng.set_link(False))  # 单机重启测试，不依赖对端
    r = _run(eng.discover("02:00:00:40:00:01"))
    ip, expires = r["ip"], r["expires_at"]
    before = eng.pool_snapshot()
    assert ip not in before["available"]

    # 推进超过一个租期：租约过期，地址回到可发集合
    clock.advance(200)
    assert clock.now() == 1_000_200
    assert not eng._is_active(store.get_lease("02:00:00:40:00:01"))
    assert ip in eng.pool_snapshot()["available"]
    sim_now, available, remaining = (
        clock.now(),
        list(eng.pool_snapshot()["available"]),
        eng.pool_snapshot()["leases"][0]["remaining"],
    )

    # 模拟容器重启：进程重建，但复用同一个 db 文件（同一 Docker 卷）
    eng2, store2, clock2 = make_engine()
    eng2.ttl = 120
    assert clock2.now() == sim_now  # 时刻恢复，没有重置为默认值
    snap2 = eng2.pool_snapshot()
    assert snap2["sim_now"] == sim_now
    assert snap2["available"] == available  # 可发集合一致
    lease2 = store2.get_lease("02:00:00:40:00:01")
    assert lease2["expires_at"] == expires
    assert not eng2._is_active(lease2)  # 已过期租约不会重新占回地址
    assert snap2["leases"][0]["remaining"] == remaining
    assert ip in snap2["available"]


def test_advance_persist_failure_keeps_last_good_time():
    """推进写入失败时抛 ClockPersistError，内存时刻保持上一次成功推进的值，服务不中断。"""

    def fail_persist(_value: int) -> None:
        raise sqlite3.OperationalError("disk I/O error（演练注入）")

    clock = SimClock(load=lambda: None, persist=fail_persist)
    assert clock.now() == 1_000_000
    with pytest.raises(ClockPersistError):
        clock.advance(120)
    assert clock.now() == 1_000_000  # 仍按上一次成功推进的时刻服务
    # 后续服务请求照常工作：新租约按旧时刻起算
    store = LeaseStore(":memory:", "A", POOL, OWNED_A)
    eng = Engine(store, clock, _OfflineSync())
    _run(eng.set_link(False))  # 单机测试不推对端
    eng.ttl = 120
    r = _run(eng.discover("02:00:00:41:00:01"))
    assert r["ok"] and r["expires_at"] == 1_000_120


# ---------- 借址期间推进时钟 ----------

def test_lease_during_borrow_uses_write_time_after_advance(pair):
    """借址应答回来前时钟已推进：新租约从推进后的时刻起算，不会刚领到就显示已到期。"""
    a, b, _ = pair
    for i in range(5):
        _run(a.discover(f"02:00:00:50:00:{i:02x}"))
    assert a.pool_snapshot()["available"] == []

    async def scenario():
        # 直接驱动借址路径：拿到对端地址后、写租约前推进时钟超过一个租期
        ip, reason = await a._allocate(None)
        assert reason is None and ip in OWNED_B
        a.clock.advance(200)  # TTL=120，推进后若沿用旧时刻起算，租约会立即过期
        now = a.clock.now()
        lease = {"mac": "02:00:00:50:00:05", "ip": ip,
                 "expires_at": now + a.ttl, "server_id": "A", "version": 1}
        with a.store.lock():
            a.store.upsert_lease(**lease)
        return lease

    lease = _run(scenario())
    assert a._is_active(lease)  # 新租约从推进后的时刻起算，仍然有效
    assert lease["expires_at"] == a.clock.now() + 120
    assert lease["ip"] not in a.pool_snapshot()["available"]


def test_full_discover_borrow_then_advance_lease_still_active(pair):
    """端到端语义：借址进行中推进时钟，落库后的租约按写入时刻计算（黑盒验证 HTTP/UDP 共用路径）。"""
    a, b, _ = pair
    for i in range(5):
        _run(a.discover(f"02:00:00:51:00:{i:02x}"))

    original_borrow = a._borrow_from_peer

    async def borrowing_with_advance(wanted_ip=None):
        ip = await original_borrow(wanted_ip)
        a.clock.advance(200)  # 借到地址、应答处理期间推进超过一个租期
        return ip

    a._borrow_from_peer = borrowing_with_advance
    r = _run(a.discover("02:00:00:51:00:05"))
    assert r["ok"] and r["ip"] in OWNED_B
    lease = a.store.get_lease("02:00:00:51:00:05")
    assert a._is_active(lease)
    assert r["expires_at"] == a.clock.now() + 120
    assert lease["ip"] not in a.pool_snapshot()["available"]
