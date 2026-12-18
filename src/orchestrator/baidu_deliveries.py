"""复用整场循环。每轮最多推进一笔百度单的一个阶段，文件和网络均在写事务外。"""
import asyncio
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from src.companion.archive_writer import COMPANION_SUBDIR
from . import baidu_evidence as evidence, baidu_ledger as ledger
from . import baidu_platform as platform, baidu_snapshots as snapshots
from .upload_platform import BridgeError, DEFINITE_REJECTIONS


DUE = """SELECT due,id,0 AS cleanup FROM baidu_deliveries WHERE due<=?
    UNION ALL SELECT cleanup_at,work_id,1 FROM baidu_snapshots WHERE cleanup_at<=?
    ORDER BY 1,2 LIMIT 1"""


def delay(attempts):
    return min(300, 15 * 2**min(5, attempts))


def due_work(store, now):
    item = store.row(DUE, (now, now))
    if not item:
        return None, None
    if item["cleanup"]:
        snapshot = store.row("SELECT * FROM baidu_snapshots WHERE work_id=? AND cleanup_at<=?", (item["id"], now))
        if not snapshot:
            return None, None
        return store.row("SELECT * FROM baidu_deliveries WHERE id=?", (snapshot["delivery_id"],)), snapshot
    return store.row("SELECT * FROM baidu_deliveries WHERE id=? AND due<=?", (item["id"], now)), None


def save(store, row, *, unaccepted=False, **values):
    with store.transaction() as db:
        if values.get("phase") == "review" and not row["request_key"]:
            values.update(proof=None, request=None, work_id=None)
        if not ledger.update(db, row, **values):
            return False
        if values.get("receipt"):
            # 清理前若查回迟到的受理，撤销释放，改为跟踪同一批次。
            db.execute("""UPDATE baidu_snapshots SET cleanup_at=NULL,error=NULL,attempts=0
                          WHERE work_id=? AND cleanup_at IS NOT NULL""", (row["work_id"],))
        elif unaccepted or values.get("phase") in ("succeeded", "closed") or (
                values.get("phase") == "review" and not row["request_key"]):
            ledger.release(db, row)
        return True


def recovered(store, row, proof, fresh, now):
    """发单前只在原有文件全部未变、排除项有确定恢复依据时重新准备。"""
    if row["request_key"]:
        return False
    prior, current = proof["gate"], fresh["gate"]
    if any(prior[k] != current[k] for k in ("uid", "room", "root", "recording_root", "ended", "history")):
        return False
    if any(fresh[group].get(k) != v for group in ("videos", "origin", "files") for k, v in proof[group].items()):
        return False
    # 同代次补导有独立的事务撤销入口。未登记的摘要替换不能借其它恢复绕过核对。
    if proof["files"] and proof["files"] != fresh["files"]:
        return False
    growth = any(len(fresh[k]) > len(proof[k]) for k in ("videos", "origin", "files"))
    if not growth:
        return False
    snapshots.verify(store, row, proof)
    with store.transaction() as db:
        evidence.require(evidence.gate(db, row, now) == current, "准备后的场次已变化")
        ledger.withdraw(db, row, "waiting", "可用文件已恢复，重新准备", due=current["deadline"])
    return True


def commit_intent(uploads, row, proof, now, *, skip_snapshot_verify=False):
    uploads.require_writable()
    uploads.expected_deployment(row["deployment"])
    store = uploads.store.ledger
    if not skip_snapshot_verify:
        snapshots.verify(store, row, proof)
    key = row["request_key"] or str(uuid4())
    with store.transaction() as db:
        evidence.require(evidence.gate(db, row, now) == proof["gate"], "发单条件发生变化")
        if not ledger.update(db, row, phase="sending", reason="等待确认平台是否受理",
                             request_key=key, due=now + 60):
            return False
    row.update(request_key=key, phase="sending", version=row["version"] + 1)
    return True


class BaiduDeliveries:
    PREPARED_CACHE_TTL_SEC = 30.0
    PREPARED_CACHE_MAX = 64

    def __init__(self, uploads, clock, companion=None):
        self.uploads, self.clock, self.companion = uploads, clock, companion
        self.busy = set()
        self._prepared_cache: dict[tuple[str, int], tuple[float, float, dict]] = {}

    def _remember_prepared(self, delivery_id: str, version: int, now_clock: float, account: dict) -> None:
        now_mono = time.monotonic()
        expired = [
            key for key, (cached_mono, cached_clock, _) in self._prepared_cache.items()
            if not (0.0 <= now_mono - cached_mono <= self.PREPARED_CACHE_TTL_SEC
                    and 0.0 <= now_clock - cached_clock <= self.PREPARED_CACHE_TTL_SEC)
        ]
        for key in expired:
            self._prepared_cache.pop(key, None)
        while len(self._prepared_cache) >= self.PREPARED_CACHE_MAX:
            self._prepared_cache.pop(next(iter(self._prepared_cache)))
        self._prepared_cache[(delivery_id, version)] = (now_mono, now_clock, dict(account))

    def _consume_prepared(self, row, proof, now_clock: float) -> dict | None:
        """30 秒内同版本首次发单且无排除项、库内检查号与快照/meta 未变时，复用 prepare() 结论。"""
        entry = self._prepared_cache.pop((row["id"], row["version"]), None)
        if entry is None or row["request_key"] or proof.get("backup_warning"):
            return None
        cached_mono, cached_clock, account = entry
        now_mono = time.monotonic()
        if not (0.0 <= now_mono - cached_mono <= self.PREPARED_CACHE_TTL_SEC
                and 0.0 <= now_clock - cached_clock <= self.PREPARED_CACHE_TTL_SEC):
            return None
        with self.store.read_snapshot() as db:
            chk = db.execute(
                "SELECT version FROM session_checks WHERE target_id=? AND session_key=?",
                (row["target_id"], row["session_key"]),
            ).fetchone()
            if (chk["version"] if chk else 0) != proof["gate"]["check"]:
                return None
            snap = db.execute(
                "SELECT root, work_id FROM baidu_snapshots WHERE work_id=? AND delivery_id=? AND cleanup_at IS NULL",
                (row["work_id"], row["id"]),
            ).fetchone()
            if not snap:
                return None
        try:
            snap_folder = snapshots.folder_of(snap)
        except (BridgeError, OSError, ValueError):
            return None
        if not Path(snap["root"]).is_dir() or not snap_folder.is_dir():
            return None
        files = proof.get("files") or {}
        if "meta.json" in files:
            try:
                if evidence.source_id(Path(proof["gate"]["root"]) / COMPANION_SUBDIR / "meta.json") != files["meta.json"]:
                    return None
            except OSError:
                return None
        return account

    @property
    def store(self):
        return self.uploads.store.ledger

    async def bound(self, row, path, **kwargs):
        await asyncio.to_thread(self.uploads.expected_deployment, row["deployment"])
        return await self.uploads.core.bound_request(row["deployment"], path, baidu=True, **kwargs)

    def check_writer(self, row):
        if self.companion and ledger.includes_companion(row):
            runner = self.companion._runners.get((row["target_id"], row["session_key"]))
            if runner and (not runner.task or not runner.task.done()):
                evidence.waiting("等待伴随采集及 34 榜收尾")

    async def check(self, row):
        self.check_writer(row)
        await asyncio.to_thread(self.uploads.expected_deployment, row["deployment"])
        return await platform.check_account(self.uploads.core, row["deployment"],
                                            json.loads(row["binding"])["account"], automatic=True)

    async def prepare(self, row, stop):
        # 正常收尾和可恢复退避先查本地，未到条件无需请求账号或打开素材。
        self.check_writer(row)
        def eligible():
            with self.store.read_snapshot() as db:
                evidence.gate(db, row, self.clock())
        await asyncio.to_thread(eligible)
        account = await self.check(row)
        proof = await asyncio.to_thread(evidence.inspect, self.store, row, self.clock())
        request = await asyncio.to_thread(snapshots.prepare, self.store, row, proof, self.clock(), stop)
        now = self.clock()
        saved = await asyncio.to_thread(save, self.store, row, phase="prepared", proof=ledger.encode(proof),
                                        backup_warning=proof["backup_warning"],
                                        request=ledger.encode(request), due=now, attempts=0, reason="已准备，等待发单")
        if saved:
            self._remember_prepared(row["id"], row["version"] + 1, now, account)

    async def lookup(self, row):
        try:
            return await self.bound(row, "/submissions/result", key=row["request_key"])
        except BridgeError as exc:
            if exc.status == 404 and exc.code == "submission_not_found":
                return None
            raise

    async def send(self, row, stop):
        proof = json.loads(row["proof"])
        if row["request_key"]:
            # 不依赖账号列表。先查回，只有原部署明确查无才考虑原文重放。
            data = await self.lookup(row)
            if data is not None:
                await self.accept(row, data, proof)
                return
            row["unaccepted"] = True
            evidence.require(not row["notice"], "原请求查无且发单条件已改变，停止重放")
        account = None
        if not row["request_key"]:
            account = await asyncio.to_thread(self._consume_prepared, row, proof, self.clock())
        short_window_hit = account is not None
        if account is None:
            account = await self.check(row)
            fresh = await asyncio.to_thread(evidence.inspect, self.store, row, self.clock())
            # B 站开关也会推进 session_checks，完整重验已通过时采用最新检查号。
            proof["gate"]["check"] = fresh["gate"]["check"]
            if not all(proof[k] == value for k, value in fresh.items()):
                if await asyncio.to_thread(recovered, self.store, row, proof, fresh, self.clock()):
                    return
                raise BridgeError("baidu_review", "准备后场次或文件已变化")
        self.check_writer(row)
        if stop.is_set() or not await asyncio.to_thread(
            commit_intent, self.uploads, row, proof, self.clock(), skip_snapshot_verify=short_window_hit
        ):
            return
        if stop.is_set():
            return
        # 这里只记录本次尝试的结论。再次 POST 后先前的查无结论立即失效。
        row["unaccepted"] = False
        try:
            data = await self.bound(row, "/submissions", body=json.loads(row["request"]), key=row["request_key"])
        except BridgeError as exc:
            if 400 <= exc.status < 500 and exc.code in DEFINITE_REJECTIONS and exc.code != "work_id_mismatch":
                row["unaccepted"] = True
            raise
        await self.accept(row, data, proof, queued=account["queued"])

    async def accept(self, row, data, proof, *, queued=False):
        accepted = platform.receipt(data, row, proof)
        await asyncio.to_thread(save, self.store, row, phase="tracking", receipt=ledger.encode(accepted),
                                batch_id=accepted["batch_id"], attempts=0, due=self.clock() + 30,
                                reason="平台已受理，等待账号或引擎恢复" if queued else "平台已受理，等待执行结果")

    async def status(self, row):
        data = await self.bound(row, "/submissions/status", key=row["request_key"])
        return platform.result(data, json.loads(row["receipt"]), json.loads(row["proof"])["directories"])

    async def track(self, row):
        result = await self.status(row)
        phase, reason = "tracking", "平台执行中"
        if result["issues"]:
            phase, reason = "review", "批次存在异常，请查看文件与目录结果"
        elif result["terminal"]:
            phase, reason = "succeeded", None
        values = dict(due=None if result["terminal"] else self.clock() + 30)
        summary = ledger.encode(result)
        if row["result"] != summary or row["phase"] != phase or row["reason"] != reason:
            values.update(phase=phase, reason=reason, attempts=0, result=summary)
        await asyncio.to_thread(save, self.store, row, **values)

    def failed(self, row, exc):
        now = self.clock()
        if isinstance(exc, FileNotFoundError):
            root = self.store.row("SELECT recording_root FROM recording_sessions WHERE target_id=? AND session_key=?",
                                  (row["target_id"], row["session_key"]))
            try:
                if root and root["recording_root"]:
                    Path(root["recording_root"]).stat()
                    exc = BridgeError("missing_file", "正式文件或交付快照缺失，请核对")
            except OSError:
                exc = BridgeError("file_busy", "录像盘暂时不可用，将自动重试", 503)
        if not isinstance(exc, BridgeError):
            if isinstance(exc, (OSError, sqlite3.Error)):
                exc = BridgeError("file_busy", "读写暂时失败，将自动重试（" + type(exc).__name__ + "）", 503)
            else:
                exc = BridgeError("invalid_data", "本地档案或平台回执格式异常，请核对")
        retry = exc.status >= 500 and exc.code != "protocol"
        values = dict(reason=exc.message[:400], attempts=row["attempts"] + 1)
        if retry:
            when = now + max(30 if row["receipt"] else 0, delay(row["attempts"]))
            if getattr(exc, "retry_at", 0) > now:
                when = exc.retry_at
            values["due"] = when
        else:
            values.update(phase="review", due=None)
            if row["receipt"]:
                values["due"] = now + max(30, delay(row["attempts"]))
            elif row["request_key"] and not row.get("unaccepted") and exc.code != "work_id_mismatch":
                # 部署暂不可核实或回包碎损时继续查回，禁止因连续两次缺头永久失去原单。
                values["due"] = now + max(30, delay(row["attempts"]))
                if not row["notice"]:
                    values["notice"] = "回执无法确认，仅查询原单"
        if row["work_id"] and not row["request_key"] and retry:
            snapshot = self.store.row("SELECT * FROM baidu_snapshots WHERE work_id=?", (row["work_id"],))
            if snapshot and snapshot["owner"]:
                try:
                    snapshots.cleanup_files(self.store, snapshot, incomplete=True)
                except (BridgeError, OSError):
                    pass  # 已登记，下一次准备或明确作废时再核对。
        save(self.store, row, unaccepted=bool(row.get("unaccepted") and not retry and not row["receipt"]), **values)

    async def confirm_terminal(self, row):
        result = await self.status(row)
        evidence.require(result["terminal"], "原批次任务或目录仍在执行，不能释放快照")
        async with asyncio.timeout(60):
            await platform.no_active_references(self.uploads.core, row)
        await asyncio.to_thread(self.uploads.expected_deployment, row["deployment"])
        return result

    async def close(self, target, delivery_id, version):
        self.uploads.require_writable()
        row = await asyncio.to_thread(self.store.row, "SELECT * FROM baidu_deliveries WHERE target_id=? AND id=?",
                                      (target, delivery_id))
        evidence.require(row and row["version"] == version and row["phase"] == "review" and row["receipt"]
                         and delivery_id not in self.busy, "不属于可结案的原单或状态已变化，请刷新")
        self.busy.add(delivery_id)
        try:
            result = await self.confirm_terminal(row)
            self.uploads.require_writable()
            done = await asyncio.to_thread(save, self.store, row, phase="closed", due=None,
                                           result=ledger.encode(result), reason="人工核实结案，不再重试")
            evidence.require(done, "交付状态已变化，保留快照")
            return {"closed": True}
        except TimeoutError:
            raise BridgeError("in_use", "引用核对超时，保留快照", 503) from None
        finally:
            self.busy.discard(delivery_id)

    async def cleanup(self, row, snapshot):
        error = None
        try:
            if row["work_id"] == snapshot["work_id"] and row["request_key"]:
                if row["phase"] == "review" and row["due"] is None and not row["receipt"]:
                    # 拒单、终止重放均须二次查无。断网和缺头仍保留，不靠本机标记删除。
                    data = await self.lookup(row)
                    if data is not None:
                        await self.accept(row, data, json.loads(row["proof"]))
                        return
                    await asyncio.to_thread(self.uploads.expected_deployment, row["deployment"])
                elif row["phase"] == "closed":
                    await self.confirm_terminal(row)
                else:
                    evidence.require(row["phase"] == "succeeded", "原单仍在使用")
            await asyncio.to_thread(snapshots.cleanup_files, self.store, snapshot)
        except (OSError, BridgeError, ValueError) as exc:
            error = exc.message if isinstance(exc, BridgeError) else "清理暂未完成，保留已登记的快照"

        def finish():
            with self.store.transaction() as db:
                if error:
                    db.execute("""UPDATE baidu_snapshots SET cleanup_at=?,attempts=attempts+1,error=?
                        WHERE work_id=?""", (self.clock() + delay(snapshot["attempts"]), error, snapshot["work_id"]))
                else:
                    db.execute("DELETE FROM baidu_snapshots WHERE work_id=?", (snapshot["work_id"],))
        await asyncio.to_thread(finish)

    async def step(self, stop):
        row, snapshot = await asyncio.to_thread(due_work, self.store, self.clock())
        if not row or stop.is_set() or row["id"] in self.busy:
            return
        self.busy.add(row["id"])
        try:
            if snapshot:
                await self.cleanup(row, snapshot)
            elif row["receipt"]:
                await self.track(row)
            elif row["request"]:
                await self.send(row, stop)
            else:
                await self.prepare(row, stop)
        except (BridgeError, OSError, sqlite3.Error, ValueError, TypeError, LookupError, RuntimeError) as exc:
            if snapshot:
                raise
            await asyncio.to_thread(self.failed, row, exc)
        finally:
            self.busy.discard(row["id"])
