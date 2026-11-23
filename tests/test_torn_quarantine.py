"""断写隔离、诊断读取与整块修复、崩溃恢复的验收测试。"""

import json
import os
import threading
import time

import pytest

from app.disk_manager import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    DiskManager,
    QuarantineError,
    SimulatedFlushError,
    StaleWriteError,
    TornWriteError,
)

from conftest import all_hashes, fixed


def _journal_files(data_dir):
    return sorted(n for n in os.listdir(data_dir) if n.startswith("journal-"))


def _quarantine_file(data_dir):
    return os.path.join(data_dir, "quarantine.json")


def _read_raw(manager, disk_id, block):
    path = os.path.join(manager.data_dir, manager.disks[disk_id].filename)
    with open(path, "rb") as fh:
        fh.seek(block * BLOCK_SIZE)
        return fh.read(BLOCK_SIZE)


def _img_path(manager, disk_id):
    return os.path.join(manager.data_dir, manager.disks[disk_id].filename)


# ------------------------------------------------------------- 断写核心行为
def test_torn_write_splits_block_and_quarantines(manager, disk_files):
    disk_id = manager.mounted_id
    before = _read_raw(manager, disk_id, 0)
    before_hashes = all_hashes(disk_files)

    with pytest.raises(TornWriteError) as exc:
        manager.write_block(0, fixed("TORN-NEW-DATA"), torn=True)
    assert "断写" in str(exc.value)

    raw = _read_raw(manager, disk_id, 0)
    # 前 32 字节是新数据，后 32 字节是旧值
    assert raw[:32] == fixed("TORN-NEW-DATA")[:32]
    assert raw[32:] == before[32:]
    assert raw != before
    # 只有目标块所在镜像变了，另一份盘不动
    after_hashes = all_hashes(disk_files)
    changed = {k for k in before_hashes if before_hashes[k] != after_hashes[k]}
    assert changed == {disk_id}
    assert (disk_id, 0) in manager.quarantine


def test_torn_write_with_exact_half_content(manager):
    """边界：如果新数据后 32 字节恰好与旧值相同，断写后整块与完整写入一致，
    但隔离标记仍必须存在（是否隔离取决于“断写”这一事实，不是内容比较）。"""
    disk_id = manager.mounted_id
    before = _read_raw(manager, disk_id, 1)
    payload = b"N" * 32 + before[32:]
    with pytest.raises(TornWriteError):
        manager.write_block(1, payload, torn=True)
    assert _read_raw(manager, disk_id, 1) == payload
    assert (disk_id, 1) in manager.quarantine


def test_normal_read_rejects_quarantined_block(manager):
    with pytest.raises(TornWriteError):
        manager.write_block(2, fixed("TORN"), torn=True)
    with pytest.raises(QuarantineError) as exc:
        manager.read_block(2)
    assert "隔离" in str(exc.value)
    # 其他块不受影响
    assert len(manager.read_block(3)["data"]) == BLOCK_SIZE


def test_diagnostic_read_views_full_block_without_lifting_quarantine(manager):
    disk_id = manager.mounted_id
    with pytest.raises(TornWriteError):
        manager.write_block(2, fixed("TORN"), torn=True)

    diag = manager.diagnostic_read(2)
    assert diag["diagnostic"] is True
    assert diag["quarantined"] is True
    assert len(diag["data"]) == BLOCK_SIZE
    assert diag["data"].startswith("TORN")
    # 诊断读取不解除隔离
    with pytest.raises(QuarantineError):
        manager.read_block(2)
    assert (disk_id, 2) in manager.quarantine


def test_full_write_repairs_and_clears_quarantine(manager):
    disk_id = manager.mounted_id
    with pytest.raises(TornWriteError):
        manager.write_block(4, fixed("TORN-DAMAGE"), torn=True)
    assert (disk_id, 4) in manager.quarantine

    res = manager.write_block(4, fixed("REPAIRED-FULL"), note="值班员整块修复")
    assert res["write"]["status"] == "done"
    assert (disk_id, 4) not in manager.quarantine
    assert manager.read_block(4)["data"].startswith("REPAIRED-FULL")


def test_quarantine_survives_swap_disk_and_affects_only_origin_disk(manager):
    disk_a = manager.mounted_id
    disk_b = next(d for d in manager.disks if d != disk_a)
    with pytest.raises(TornWriteError):
        manager.write_block(5, fixed("TORN-ON-A"), torn=True)

    # 换到 B：B 的同一块未隔离，可正常读写
    manager.plug(disk_b)
    assert manager.read_block(5)["data"]
    manager.write_block(5, fixed("B-OK"))
    assert manager.read_block(5)["data"].startswith("B-OK")
    # A 的隔离标记依然在
    assert (disk_a, 5) in manager.quarantine

    # 换回 A：普通读仍被拒绝；完整写入后才解除
    manager.plug(disk_a)
    with pytest.raises(QuarantineError):
        manager.read_block(5)
    manager.write_block(5, fixed("A-REPAIRED"))
    assert (disk_a, 5) not in manager.quarantine
    assert manager.read_block(5)["data"].startswith("A-REPAIRED")


def test_simulated_flush_failure_keeps_quarantine_and_content(manager):
    disk_id = manager.mounted_id
    with pytest.raises(TornWriteError):
        manager.write_block(6, fixed("TORN-KEEP"), torn=True)
    broken = _read_raw(manager, disk_id, 6)

    manager.set_fail_simulation(True)
    with pytest.raises(SimulatedFlushError):
        manager.write_block(6, fixed("WONT-LAND"))
    assert _read_raw(manager, disk_id, 6) == broken
    assert (disk_id, 6) in manager.quarantine

    manager.set_fail_simulation(False)
    manager.write_block(6, fixed("NOW-REPAIRED"))
    assert (disk_id, 6) not in manager.quarantine


def test_stale_write_keeps_quarantine(manager):
    disk_id = manager.mounted_id
    other = next(d for d in manager.disks if d != disk_id)
    with pytest.raises(TornWriteError):
        manager.write_block(7, fixed("TORN-STALE"), torn=True)
    broken = _read_raw(manager, disk_id, 7)

    manager.set_gate(False)
    q = manager.write_block(7, fixed("STALE-REPAIR"))
    manager.plug(other)
    with pytest.raises(StaleWriteError):
        manager.release_one(q["write"]["id"])
    assert _read_raw(manager, disk_id, 7) == broken
    assert (disk_id, 7) in manager.quarantine


def test_torn_flag_is_queued_and_reported(manager):
    manager.set_gate(False)
    q = manager.write_block(8, fixed("TORN-QUEUED"), torn=True)
    assert q["queued"] is True
    assert q["write"]["torn"] is True
    with pytest.raises(TornWriteError):
        manager.release_one(q["write"]["id"])
    assert (manager.mounted_id, 8) in manager.quarantine


def test_reseed_clears_quarantine(manager):
    disk_id = manager.mounted_id
    with pytest.raises(TornWriteError):
        manager.write_block(9, fixed("TORN-RESEED"), torn=True)
    assert manager.quarantine
    manager.reseed()
    assert manager.quarantine == set()
    assert manager.read_block(9)["data"].startswith("[disk-")
    with open(_quarantine_file(manager.data_dir), encoding="utf-8") as fh:
        assert json.load(fh)["blocks"] == []


# ------------------------------------------------------------- 崩溃恢复
def test_quarantine_persists_across_restart(data_dir):
    mgr = DiskManager(data_dir)
    disk_id = mgr.mounted_id
    with pytest.raises(TornWriteError):
        mgr.write_block(10, fixed("TORN-PERSIST"), torn=True)
    broken = _read_raw(mgr, disk_id, 10)

    restarted = DiskManager(data_dir)
    assert (disk_id, 10) in restarted.quarantine
    assert _read_raw(restarted, disk_id, 10) == broken
    with pytest.raises(QuarantineError):
        restarted.read_block(10)


def test_recover_half_torn_write_before_quarantine_commit(data_dir):
    """模拟断写镜像已写一半、隔离清单尚未提交时进程退出。"""
    mgr = DiskManager(data_dir)
    disk_id = mgr.mounted_id
    before = _read_raw(mgr, disk_id, 11)
    img = _img_path(mgr, disk_id)

    # 手造“断写已改镜像但未写隔离”的中间状态
    half = fixed("TORN-HALF")[:32] + before[32:]
    with open(img, "r+b") as fh:
        fh.seek(11 * BLOCK_SIZE)
        fh.write(half)

    # 用真实的日志写入函数造一条未提交事务
    mgr._write_journal(
        {
            "disk_id": disk_id,
            "disk_name": mgr.disks[disk_id].name,
            "block": 11,
            "old_prefix": mgr._b64(before[:32]),
            "old_suffix": mgr._b64(before[32:]),
            "was_quarantined": False,
            "torn": True,
        }
    )
    assert _journal_files(data_dir)

    restarted = DiskManager(data_dir)
    # 内容和隔离标记一起回到操作前
    assert _read_raw(restarted, disk_id, 11) == before
    assert (disk_id, 11) not in restarted.quarantine
    assert restarted.read_block(11)["data"] == before.decode("latin-1")
    assert _journal_files(data_dir) == []


def test_recover_mid_repair_restores_quarantine(data_dir):
    """修复做到一半退出：镜像可能已改，隔离清单仍为“已隔离”。

    日志记录了旧内容与 was_quarantined=True，重启应回到损坏态且仍隔离。
    """
    mgr = DiskManager(data_dir)
    disk_id = mgr.mounted_id
    with pytest.raises(TornWriteError):
        mgr.write_block(12, fixed("TORN-REPAIR"), torn=True)
    broken = _read_raw(mgr, disk_id, 12)
    assert (disk_id, 12) in mgr.quarantine

    # 修复已经开始：镜像写成新内容，但隔离清单还没提交、日志还在
    half_repaired = fixed("REPAIR-NEW")[:32] + broken[32:]
    with open(_img_path(mgr, disk_id), "r+b") as fh:
        fh.seek(12 * BLOCK_SIZE)
        fh.write(half_repaired)
    mgr._write_journal(
        {
            "disk_id": disk_id,
            "disk_name": mgr.disks[disk_id].name,
            "block": 12,
            "old_prefix": mgr._b64(broken[:32]),
            "old_suffix": mgr._b64(broken[32:]),
            "was_quarantined": True,
            "torn": False,
        }
    )

    restarted = DiskManager(data_dir)
    assert _read_raw(restarted, disk_id, 12) == broken
    assert (disk_id, 12) in restarted.quarantine
    with pytest.raises(QuarantineError):
        restarted.read_block(12)


def test_journal_removed_after_successful_commit(manager, data_dir):
    manager.write_block(13, fixed("COMMIT-OK"))
    assert _journal_files(data_dir) == []
    manager.read_block(13)


def test_reseed_during_slow_write_makes_it_stale(manager, disk_files):
    """重新播种把代次重置为 1；播种前发起的慢写不能因代次撞上而落盘。"""
    errors = []

    def slow():
        try:
            manager.write_block(15, fixed("SLOW-ACROSS-RESEED"), delay=0.6)
        except StaleWriteError as exc:
            errors.append(exc)

    t = threading.Thread(target=slow)
    t.start()
    time.sleep(0.2)
    manager.reseed()
    t.join()
    assert len(errors) == 1
    assert manager.read_block(15)["data"].startswith("[disk-")


def test_reseed_during_slow_torn_write_leaves_no_quarantine(manager):
    errors = []

    def slow():
        try:
            manager.write_block(16, fixed("TORN-ACROSS-RESEED"), delay=0.6, torn=True)
        except StaleWriteError as exc:
            errors.append(exc)

    t = threading.Thread(target=slow)
    t.start()
    time.sleep(0.2)
    manager.reseed()
    t.join()
    assert len(errors) == 1
    assert manager.quarantine == set()
    assert manager.read_block(16)["data"].startswith("[disk-")
