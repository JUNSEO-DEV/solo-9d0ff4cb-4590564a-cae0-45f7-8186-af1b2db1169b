"""虚拟磁盘热换盘演练的核心引擎。

模型说明
--------
* 两份本地盘镜像(``disk_a.img`` / ``disk_b.img``)，每份由固定数量的定长块组成。
* 一个“槽位”同一时刻最多挂载一份盘，运维可在槽位上拔盘、换盘。
* 每次插拔都会令槽位的 ``mount_generation``(挂载代次) +1；一次写入在入队/校验时
  捕获当前代次，真正落盘前再次比对，代次不一致即判定为“失效写入”。
  因此换盘后再放行的旧写入一律拒绝，即使把原盘插回也不会改动任何镜像。
* 写入门(open/paused)控制写入是直接落盘还是先进入 pending 队列。暂停期间仍可
  换盘、读盘，并对“当前挂载的盘”发起新写入(同样进入队列)。
* 每个块有独立锁，不同块的写入可以真正并行；同一把块锁保证同块写入串行、
  落盘的整块写入不会撕裂。
* 可选“模拟断写”：只把块的前半段换成新数据、后半段保留旧值，落盘后该块被
  隔离（普通读报错，诊断读可看镜像真实内容），只有普通整块写入成功才解除。
  每次块改动都用 ``journal-*.json`` 事务日志记录旧半块与旧隔离状态，进程在
  改到一半退出时，重启会把“块内容 + 隔离标记”一起回滚到操作前。
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional

BLOCK_SIZE = 64
HALF_BLOCK = BLOCK_SIZE // 2
BLOCK_COUNT = 32
META_FILENAME = "disks.json"
QUARANTINE_FILENAME = "quarantine.json"
JOURNAL_PREFIX = "journal-"


class DiskError(Exception):
    """可展示给前端的业务错误。"""


class StaleWriteError(DiskError):
    """写入落盘前槽位发生过换盘，写入失效。"""


class SimulatedFlushError(DiskError):
    """模拟落盘失败。"""


class TornWriteError(DiskError):
    """模拟断写：只落下前半个块，块随即被隔离。"""


class QuarantineError(DiskError):
    """普通读取命中已隔离（断写损坏）的块。"""


@dataclass
class DiskInfo:
    disk_id: str
    name: str
    filename: str

    def to_dict(self) -> dict:
        return {"disk_id": self.disk_id, "name": self.name, "filename": self.filename}


@dataclass
class PendingWrite:
    id: str
    disk_id: str            # 发起写入时挂载的盘
    disk_name: str
    block: int
    payload: bytes
    mount_generation: int   # 发起时捕获的槽位代次
    delay: float
    created_at: float
    note: str = ""
    torn: bool = False       # 模拟断写：只落前半个块
    reset_epoch: int = 0     # 发起时的播种纪元，重新播种后旧写入一律失效
    status: str = "pending"  # pending / done / stale / failed / torn
    error: str = ""

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "disk_id": self.disk_id,
            "disk_name": self.disk_name,
            "block": self.block,
            "payload": self.payload.decode("latin-1"),
            "mount_generation": self.mount_generation,
            "delay": self.delay,
            "created_at": self.created_at,
            "note": self.note,
            "torn": self.torn,
            "reset_epoch": self.reset_epoch,
            "status": self.status,
            "error": self.error,
        }


def _seed_block_content(disk_name: str, block: int) -> bytes:
    text = f"[{disk_name} block {block:02d}] " + ("seed-" + str(block)) * 8
    return text.encode("utf-8")[:BLOCK_SIZE].ljust(BLOCK_SIZE, b".")


class DiskManager:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.meta_path = os.path.join(self.data_dir, META_FILENAME)

        self._lock = threading.RLock()           # 保护槽位/队列/元数据
        self._block_locks: Dict[int, threading.Lock] = {
            i: threading.Lock() for i in range(BLOCK_COUNT)
        }
        self.disks: Dict[str, DiskInfo] = {}
        self.mounted_id: Optional[str] = None
        self.mount_generation = 0
        self.gate_open = True                    # True=放行, False=暂停
        self.fail_simulation = False
        # 播种纪元：每次重新播种 +1。重新播种会把挂载代次重置为 1，
        # 单靠代次无法区分“播种前发起的慢写”，故用单调递增的纪元兜底。
        self.reset_epoch = 0
        # 断写隔离：{(disk_id, block)}。镜像内块数据一旦断写即为损坏，
        # 隔离标记挂在“盘+块”上，换盘不会丢失，只有整块写入成功落盘才解除。
        self.quarantine: set[tuple[str, int]] = set()
        self.pending: Dict[str, PendingWrite] = {}
        self.event_log: List[dict] = []
        self._log_max = 200

        self._load_or_seed()
        self._load_quarantine()
        self._recover_journal()

    # ------------------------------------------------------------------ 初始化
    def _load_or_seed(self) -> None:
        if os.path.exists(self.meta_path):
            with open(self.meta_path, "r", encoding="utf-8") as fh:
                meta = json.load(fh)
            for item in meta["disks"]:
                info = DiskInfo(**item)
                if not os.path.exists(self._path_for(info)):
                    raise DiskError(f"镜像文件缺失: {info.filename}")
                self.disks[info.disk_id] = info
        else:
            seeds = [
                ("disk-A", "disk_a.img"),
                ("disk-B", "disk_b.img"),
            ]
            for name, filename in seeds:
                disk_id = str(uuid.uuid4())
                self.disks[disk_id] = DiskInfo(disk_id, name, filename)
                self._seed_image(self.disks[disk_id])
            self._write_meta()
        # 默认挂载第一块盘(A)，记为第 1 代
        first = sorted(self.disks.values(), key=lambda d: d.filename)[0]
        self.mounted_id = first.disk_id
        self.mount_generation = 1
        self._log("init", f"初始化完成，默认挂载 {first.name}，挂载代次=1")

    def _seed_image(self, info: DiskInfo) -> None:
        path = self._path_for(info)
        with open(path, "wb") as fh:
            for block in range(BLOCK_COUNT):
                fh.write(_seed_block_content(info.name, block))

    def reseed(self) -> None:
        """重新生成两份镜像并恢复初始状态（演练重置）。"""
        # 持有全部块锁后再改镜像，避免与在途落盘事务交错；
        # 顺序固定为 0..N-1，不会与单块写入形成死锁环。
        with contextlib.ExitStack() as stack:
            for block in range(BLOCK_COUNT):
                stack.enter_context(self._block_locks[block])
            with self._lock:
                # 先清隔离状态：播种即视为把损坏块全部修复
                self.quarantine.clear()
                self._save_quarantine()
                self._clear_journal()
                for info in self.disks.values():
                    self._seed_image(info)
                self.pending.clear()
                self.gate_open = True
                self.fail_simulation = False
                first = sorted(self.disks.values(), key=lambda d: d.filename)[0]
                self.mounted_id = first.disk_id
                self.mount_generation = 1
                self.reset_epoch += 1
                self._log("reseed", "两份镜像已重新生成，槽位、写入门与断写隔离均已重置")

    # ------------------------------------------------------- 隔离状态的持久化
    def _quarantine_path(self) -> str:
        return os.path.join(self.data_dir, QUARANTINE_FILENAME)

    def _load_quarantine(self) -> None:
        path = self._quarantine_path()
        if not os.path.exists(path):
            return
        try:
            with open(path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
            self.quarantine = {
                (str(item["disk_id"]), int(item["block"])) for item in raw.get("blocks", [])
            }
        except (OSError, ValueError, KeyError, TypeError) as exc:  # 元数据损坏不能假装正常
            raise DiskError(f"隔离清单读取失败: {exc}")

    def _fsync_dir(self) -> None:
        """让目录项（新建/删除的文件名）也落盘。"""
        try:
            fd = os.open(self.data_dir, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _save_quarantine(self) -> None:
        """原子写隔离清单；调用方需持有 ``self._lock``。"""
        tmp = self._quarantine_path() + ".tmp"
        payload = {
            "blocks": [
                {"disk_id": disk_id, "block": block}
                for disk_id, block in sorted(self.quarantine)
            ]
        }
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._quarantine_path())
        self._fsync_dir()

    # ---------------------------------------------------- 断写/修复的事务日志
    def _journal_glob_prefix(self) -> str:
        return os.path.join(self.data_dir, JOURNAL_PREFIX)

    @staticmethod
    def _b64(data: bytes) -> str:
        return base64.b64encode(data).decode("ascii")

    @staticmethod
    def _unb64(text: str) -> bytes:
        return base64.b64decode(text.encode("ascii"))

    def _write_journal(self, entry: dict) -> str:
        """为一次块改动写事务日志（两个旧半块 + 旧隔离状态）。

        日志在镜像改动之前 fsync 落盘，事务结束（镜像与隔离清单都提交）
        后才删除。每次操作使用独立日志文件，不同块的写入互不阻塞。
        """
        entry = dict(entry)
        entry["ts"] = time.time()
        path = f"{self._journal_glob_prefix()}{uuid.uuid4().hex}.json"
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(entry, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        self._fsync_dir()
        return path

    @staticmethod
    def _remove_journal(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def _clear_journal(self) -> None:
        for name in os.listdir(self.data_dir):
            if name.startswith(JOURNAL_PREFIX):
                self._remove_journal(os.path.join(self.data_dir, name))
        self._fsync_dir()

    def _recover_journal(self) -> None:
        """启动时把未提交事务终结为操作前状态。

        事务日志只在“块锁内、镜像改动前”写入，因此只要日志仍在，就说明
        上次进程没走到“镜像 + 隔离清单都已提交”之后。半块写入可能已经
        改坏镜像而隔离清单尚未更新；这里用日志里的旧半块写回镜像，并恢复
        旧隔离状态，使重启后“块内容 + 隔离标记”一起回到操作前。
        """
        try:
            names = sorted(
                n for n in os.listdir(self.data_dir) if n.startswith(JOURNAL_PREFIX)
            )
        except FileNotFoundError:
            return
        for name in names:
            path = os.path.join(self.data_dir, name)
            if name.endswith(".tmp"):
                self._remove_journal(path)
                continue
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    entry = json.load(fh)
            except (OSError, ValueError):
                self._remove_journal(path)
                continue
            if not isinstance(entry, dict):
                self._remove_journal(path)
                continue

            info = self.disks.get(entry.get("disk_id"))
            try:
                block = int(entry["block"])
                before_prefix = self._unb64(entry["old_prefix"])
                before_suffix = self._unb64(entry["old_suffix"])
            except (KeyError, TypeError, ValueError):
                self._remove_journal(path)
                continue
            if (
                info is None
                or not (0 <= block < BLOCK_COUNT)
                or len(before_prefix) != HALF_BLOCK
                or len(before_suffix) != HALF_BLOCK
            ):
                self._remove_journal(path)
                continue

            with self._block_locks[block]:
                with open(self._path_for(info), "r+b") as fh:
                    fh.seek(block * BLOCK_SIZE)
                    fh.write(before_prefix + before_suffix)
                    fh.flush()
                    os.fsync(fh.fileno())

            was_quarantined = bool(entry.get("was_quarantined"))
            key = (info.disk_id, block)
            if was_quarantined:
                self.quarantine.add(key)
            else:
                self.quarantine.discard(key)
            with self._lock:
                self._save_quarantine()
                self._remove_journal(path)
                self._fsync_dir()
                self._log(
                    "recover",
                    f"启动恢复: {info.name} 块{block} 已回滚到操作前内容"
                    f"（隔离={'是' if was_quarantined else '否'}）",
                )

    def _write_meta(self) -> None:
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(
                {"disks": [d.to_dict() for d in self.disks.values()]},
                fh,
                ensure_ascii=False,
                indent=2,
            )
        os.replace(tmp, self.meta_path)

    def _path_for(self, info: DiskInfo) -> str:
        return os.path.join(self.data_dir, info.filename)

    # ------------------------------------------------------------------ 日志
    def _log(self, kind: str, message: str) -> None:
        self.event_log.append({"ts": time.time(), "kind": kind, "message": message})
        if len(self.event_log) > self._log_max:
            del self.event_log[: len(self.event_log) - self._log_max]

    # ------------------------------------------------------------------ 快照
    def _quarantine_list(self, disk_id: Optional[str] = None) -> List[dict]:
        result = []
        for q_disk_id, block in sorted(self.quarantine):
            if disk_id is not None and q_disk_id != disk_id:
                continue
            info = self.disks.get(q_disk_id)
            result.append(
                {
                    "disk_id": q_disk_id,
                    "disk_name": info.name if info else "?",
                    "block": block,
                    "mounted": q_disk_id == self.mounted_id,
                }
            )
        return result

    def snapshot(self) -> dict:
        with self._lock:
            mounted = self.disks.get(self.mounted_id) if self.mounted_id else None
            return {
                "block_size": BLOCK_SIZE,
                "block_count": BLOCK_COUNT,
                "gate_open": self.gate_open,
                "fail_simulation": self.fail_simulation,
                "mount_generation": self.mount_generation,
                "mounted": mounted.to_dict() if mounted else None,
                "disks": [d.to_dict() for d in self.disks.values()],
                "pending": [w.to_dict() for w in self.pending.values()],
                "quarantine": self._quarantine_list(),
                "event_log": list(reversed(self.event_log)),
            }

    # ------------------------------------------------------------------ 槽位
    def quarantine_snapshot(self) -> List[dict]:
        with self._lock:
            return self._quarantine_list()

    def plug(self, disk_id: str) -> dict:
        with self._lock:
            if disk_id not in self.disks:
                raise DiskError("目标盘不存在")
            if self.mounted_id == disk_id:
                raise DiskError("该盘已经在槽位上")
            info = self.disks[disk_id]
            self.mounted_id = disk_id
            self.mount_generation += 1
            self._log(
                "plug",
                f"挂载 {info.name}，挂载代次推进到 {self.mount_generation}；"
                f"此前排队的旧写入若代次不符将在放行时失效",
            )
            return {"mount_generation": self.mount_generation, "mounted": info.to_dict()}

    def unplug(self) -> dict:
        with self._lock:
            if not self.mounted_id:
                raise DiskError("槽位当前没有挂载盘")
            info = self.disks[self.mounted_id]
            self.mounted_id = None
            self.mount_generation += 1
            self._log("unplug", f"拔除 {info.name}，挂载代次推进到 {self.mount_generation}")
            return {"mount_generation": self.mount_generation}

    def set_gate(self, open_gate: bool) -> dict:
        with self._lock:
            self.gate_open = open_gate
            state = "放行(open)" if open_gate else "暂停(paused)"
            self._log("gate", f"写入门切换为 {state}")
            return {"gate_open": self.gate_open}

    def set_fail_simulation(self, enabled: bool) -> dict:
        with self._lock:
            self.fail_simulation = enabled
            self._log("fail-sim", f"模拟落盘失败 {'开启' if enabled else '关闭'}")
            return {"fail_simulation": self.fail_simulation}

    # ------------------------------------------------------------------ 校验
    def _validate(self, block: int, payload: bytes) -> None:
        if not isinstance(block, int) or not (0 <= block < BLOCK_COUNT):
            raise DiskError(f"块号必须在 0..{BLOCK_COUNT - 1} 之间")
        if not isinstance(payload, (bytes, bytearray)):
            raise DiskError("payload 必须是字节串")
        if len(payload) != BLOCK_SIZE:
            raise DiskError(f"定长块写入要求恰好 {BLOCK_SIZE} 字节，收到 {len(payload)} 字节")

    def _require_mounted(self) -> DiskInfo:
        if not self.mounted_id or self.mounted_id not in self.disks:
            raise DiskError("槽位未挂载任何盘，无法读写")
        return self.disks[self.mounted_id]

    # ------------------------------------------------------------------ 读
    def read_block(self, block: int) -> dict:
        with self._lock:
            info = self._require_mounted()
            self._validate(block, b"x" * BLOCK_SIZE)  # 只校验块号
        # 读也拿块锁，保证不会读到正在写一半的块；隔离状态在块锁内复核，
        # 防止校验与读取之间块被断写隔离
        with self._block_locks[block]:
            with self._lock:
                if (info.disk_id, block) in self.quarantine:
                    raise QuarantineError(
                        f"块已隔离：{info.name} 块{block} 曾发生断写，普通读取被拒绝；"
                        "请使用诊断读取查看镜像内容，再用整块写入修复"
                    )
            with open(self._path_for(info), "rb") as fh:
                fh.seek(block * BLOCK_SIZE)
                data = fh.read(BLOCK_SIZE)
        if len(data) != BLOCK_SIZE:
            raise DiskError("镜像读取长度异常，镜像可能已损坏")
        return {
            "disk_id": info.disk_id,
            "disk_name": info.name,
            "block": block,
            "data": data.decode("latin-1"),
        }

    def diagnostic_read(self, block: int) -> dict:
        """值班员诊断读取：绕过隔离标记，直接返回镜像中的完整块。

        仅用于查看断写后的真实内容，不解除隔离；普通读仍然报错。
        """
        with self._lock:
            info = self._require_mounted()
            self._validate(block, b"x" * BLOCK_SIZE)
            quarantined = (info.disk_id, block) in self.quarantine
        with self._block_locks[block]:
            with open(self._path_for(info), "rb") as fh:
                fh.seek(block * BLOCK_SIZE)
                data = fh.read(BLOCK_SIZE)
        if len(data) != BLOCK_SIZE:
            raise DiskError("镜像读取长度异常，镜像可能已损坏")
        return {
            "disk_id": info.disk_id,
            "disk_name": info.name,
            "block": block,
            "data": data.decode("latin-1"),
            "quarantined": quarantined,
            "diagnostic": True,
        }

    # ------------------------------------------------------------------ 写
    def write_block(
        self,
        block: int,
        payload: bytes,
        delay: float = 0.0,
        note: str = "",
        torn: bool = False,
    ) -> dict:
        """对当前挂载盘发起定长块写入。

        门放行时直接落盘；门暂停时入队等待。慢写(delay>0)在落盘前睡眠，
        以便演练“写入尚未落盘时暂停/换盘”。``torn=True`` 为模拟断写：
        只把块的前半段替换成新数据、后半段保留旧值，落盘后该块被隔离。
        """
        delay = max(0.0, float(delay))
        with self._lock:
            info = self._require_mounted()
            self._validate(block, payload)
            generation = self.mount_generation
            epoch = self.reset_epoch
            queued_note = "暂停期间排队"
            pw = PendingWrite(
                id=uuid.uuid4().hex[:12],
                disk_id=info.disk_id,
                disk_name=info.name,
                block=block,
                payload=bytes(payload),
                mount_generation=generation,
                reset_epoch=epoch,
                delay=delay,
                created_at=time.time(),
                note=note or ("直接写入" if self.gate_open else queued_note),
                torn=bool(torn),
            )
            if not self.gate_open:
                self.pending[pw.id] = pw
                self._log(
                    "enqueue",
                    f"写入已排队: {info.name} 块{block} (代次{generation}"
                    f"{'，模拟断写' if pw.torn else ''})，等待放行",
                )
                return {"queued": True, "write": pw.to_dict()}

        # 门放行：直接落盘（块锁内完成）
        self._flush(pw)
        return {"queued": False, "write": pw.to_dict()}

    def release_one(self, write_id: str) -> dict:
        with self._lock:
            pw = self.pending.get(write_id)
            if not pw:
                raise DiskError("排队写入不存在或已处理")
        return self._release(pw)

    def release_all(self) -> dict:
        results = []
        # 快照后逐个处理，处理过程中新入队的不会被误放行
        with self._lock:
            queued = list(self.pending.values())
        for pw in queued:
            if pw.status != "pending":
                continue
            try:
                self._release(pw)
            except DiskError as exc:
                results.append({"id": pw.id, "status": pw.status, "error": str(exc)})
            else:
                results.append({"id": pw.id, "status": pw.status, "error": pw.error})
        return {"results": results}

    def discard_pending(self, write_id: str) -> dict:
        with self._lock:
            pw = self.pending.pop(write_id, None)
            if not pw:
                raise DiskError("排队写入不存在或已处理")
            pw.status = "discarded"
            self._log("discard", f"已丢弃排队写入: {pw.disk_name} 块{pw.block}")
            return {"write": pw.to_dict()}

    def _release(self, pw: PendingWrite) -> dict:
        try:
            self._flush(pw)
        finally:
            # 无论成功、失效还是模拟失败，放行后都离开排队队列；
            # 结果通过 HTTP 响应与事件日志留存
            with self._lock:
                self.pending.pop(pw.id, None)
        return {"write": pw.to_dict()}

    def _flush(self, pw: PendingWrite) -> None:
        """真正落盘的唯一入口，包含慢写睡眠、失效判定与失败模拟。"""
        if pw.delay:
            time.sleep(pw.delay)

        with self._lock:
            current_info = self.disks.get(self.mounted_id) if self.mounted_id else None
            current_generation = self.mount_generation
            current_epoch = self.reset_epoch
            fail = self.fail_simulation

        # 1) 失效判定：重新播种、槽位代次变化（拔盘/换盘/插回原盘都会 +1）即拒绝
        if current_epoch != pw.reset_epoch or current_generation != pw.mount_generation or (
            current_info and current_info.disk_id != pw.disk_id
        ):
            pw.status = "stale"
            pw.error = (
                f"写入失效：发起时代次{pw.mount_generation}，当前代次{current_generation}，"
                "槽位期间发生过换盘/拔盘或重新播种，拒绝落盘（镜像保持不变）"
            )
            with self._lock:
                self._log("stale", f"写入失效: {pw.disk_name} 块{pw.block}，未改动任何镜像")
            raise StaleWriteError(pw.error)

        # 2) 模拟落盘失败：在真正写文件之前抛错，原块内容完整保留
        if fail:
            pw.status = "failed"
            pw.error = "模拟落盘失败：写入门已拒绝本次写入，镜像未被修改"
            with self._lock:
                self._log("flush-fail", f"模拟落盘失败: {pw.disk_name} 块{pw.block}，原块内容保留")
            raise SimulatedFlushError(pw.error)

        if not current_info:
            pw.status = "stale"
            pw.error = "写入失效：槽位当前为空"
            raise StaleWriteError(pw.error)

        # 3) 真正的整块写入，块锁保证定长、原子视图、不同块可并行
        with self._block_locks[pw.block]:
            # 拿锁后二次核对，防止睡眠/等锁期间发生换盘
            with self._lock:
                gen2 = self.mount_generation
                mounted2 = self.mounted_id
                epoch2 = self.reset_epoch
                fail2 = self.fail_simulation
            if epoch2 != pw.reset_epoch or gen2 != pw.mount_generation or mounted2 != pw.disk_id:
                pw.status = "stale"
                pw.error = f"写入失效：落盘前槽位代次已变为 {gen2}"
                with self._lock:
                    self._log("stale", f"写入失效(二次核对): {pw.disk_name} 块{pw.block}")
                raise StaleWriteError(pw.error)
            if fail2:
                pw.status = "failed"
                pw.error = "模拟落盘失败：镜像未被修改"
                with self._lock:
                    self._log("flush-fail", f"模拟落盘失败(二次核对): 块{pw.block}")
                raise SimulatedFlushError(pw.error)

            info = self.disks.get(pw.disk_id)
            if info is None:
                pw.status = "stale"
                pw.error = "写入失效：目标盘已不存在"
                raise StaleWriteError(pw.error)

            path = self._path_for(info)
            with open(path, "rb") as fh:
                fh.seek(pw.block * BLOCK_SIZE)
                old = fh.read(BLOCK_SIZE)
            if len(old) != BLOCK_SIZE:
                raise DiskError("镜像读取长度异常，镜像可能已损坏")
            key = (info.disk_id, pw.block)
            was_quarantined = key in self.quarantine

            # 事务开始：先把旧的两个半块与旧隔离状态 fsync 到日志，
            # 再改镜像。进程在日志写入前退出 = 操作前；在日志删除前退出，
            # 重启由恢复逻辑回滚到操作前（内容与隔离一起回退）。
            journal = self._write_journal(
                {
                    "disk_id": info.disk_id,
                    "disk_name": info.name,
                    "block": pw.block,
                    "old_prefix": self._b64(old[:HALF_BLOCK]),
                    "old_suffix": self._b64(old[HALF_BLOCK:]),
                    "was_quarantined": was_quarantined,
                    "torn": bool(pw.torn),
                }
            )

            if pw.torn:
                # 模拟断写：前 32 字节换成新数据，后 32 字节保留旧值
                new_data = pw.payload[:HALF_BLOCK] + old[HALF_BLOCK:]
            else:
                new_data = pw.payload

            with open(path, "r+b") as fh:
                fh.seek(pw.block * BLOCK_SIZE)
                fh.write(new_data)
                fh.flush()
                os.fsync(fh.fileno())

            # 提交隔离状态：断写必然隔离；普通整块写入成功才解除隔离
            with self._lock:
                if pw.torn:
                    self.quarantine.add(key)
                else:
                    self.quarantine.discard(key)
                self._save_quarantine()
                self._remove_journal(journal)
                self._fsync_dir()

        if pw.torn:
            pw.status = "torn"
            pw.error = (
                f"模拟断写：{info.name} 块{pw.block} 仅前 {HALF_BLOCK} 字节落盘，"
                f"后 {HALF_BLOCK} 字节保留旧值；该块已隔离，普通读取将被拒绝"
            )
            with self._lock:
                self._log(
                    "torn",
                    f"模拟断写: {info.name} 块{pw.block} 前半已改、后半保留旧值，"
                    "该块已隔离",
                )
            raise TornWriteError(pw.error)

        pw.status = "done"
        with self._lock:
            was_text = "，已解除隔离" if was_quarantined else ""
            self._log(
                "write",
                f"落盘成功: {info.name} 块{pw.block} "
                f"(代次{pw.mount_generation}, {len(pw.payload)}字节){was_text}",
            )
