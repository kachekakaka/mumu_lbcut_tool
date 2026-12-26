"""手动预览与确认，以及手动和自动共用的原单恢复。"""

import asyncio
import json
from pathlib import Path
import re
import time
from uuid import UUID, uuid4

import yaml

from . import recording_archive
from .segment_upload_store import DeliveryStore, draft_asset_key, for_assets, for_simulator_volumes
from .storage import ControlError
from .upload_manifest import file_snapshot, manifest_for, manifest_path, read_yaml, save_manifest, version
from .upload_platform import BridgeError, DEFINITE_REJECTIONS, identifier, protocol


def public(row):
    data = {k: row[k] for k in ("id", "work_id", "task_id", "problem")}
    data.update(automatic=bool(row["auto_target"] or row.get("session_attached")), rejected=bool(row["rejected"]),
                observed=row["observed"],
                can_continue=not any(row[k] for k in ("auto_target", "task_id", "rejected", "stopped")),
                can_revise=not row["auto_target"] and bool(row["rejected"]))
    if row.get("asset_kind") in ("origin_stream", "simulator") and row.get("target_id"):
        data.update(asset_kind=row["asset_kind"], target_id=row["target_id"],
                    session_key=row["session_key"], volume_index=row["volume_index"])
    return data


class SegmentUploads:
    def __init__(self, runtime, core, output_dir):
        self.runtime, self.core, self.output_dir = runtime, core, output_dir
        self.store = DeliveryStore(runtime)
        self.previews = {}
        self.in_flight = set()

    def writable(self):
        return self.runtime.state == "running"

    def require_writable(self):
        if not self.writable():
            raise BridgeError("upload_paused", "控制台尚未就绪或正在关闭", 503)

    def expected_deployment(self, requested=None):
        path = self.runtime.config.data_dir / "settings.json"
        try:
            deployment = json.loads(path.read_text(encoding="utf-8")).get("upload_deployment")
        except FileNotFoundError:
            deployment = None
        except (OSError, ValueError, AttributeError) as exc:
            raise BridgeError("binding", f"无法读取工作区的上传绑定：{path}") from exc
        if deployment is None:
            raise BridgeError("binding", f"此 MuMu 工作区尚未绑定上传平台，请在整合包中重试上传后台：{path}")
        try:
            if str(UUID(deployment, version=4)) != deployment:
                raise ValueError()
        except (ValueError, TypeError, AttributeError):
            raise BridgeError("binding", f"工作区保存的上传部署编号无效，请核对原工作区设置：{path}") from None
        if requested is not None and requested != deployment:
            raise BridgeError("binding", "此安排属于其他上传部署，请核对原单")
        return deployment

    def current_simulator_volume(self, target_id, session_key, volume_index, *, allow_aborted=False):
        with self.store.ledger.read_snapshot() as db:
            row = db.execute(
                """SELECT v.*, r.recording_root AS session_root, r.recording_directory, r.title AS room_title,
                          r.room_id AS session_room, r.anchor_uid AS session_uid,
                          t.nickname, t.raw AS target_raw
                   FROM simulator_volumes v
                   JOIN recording_sessions r ON r.target_id=v.target_id AND r.session_key=v.session_key
                   LEFT JOIN targets t ON t.id=v.target_id
                   WHERE v.target_id=? AND v.session_key=? AND v.volume_index=?""",
                (target_id, session_key, volume_index),
            ).fetchone()
            if not row:
                raise BridgeError("segment_not_found", "找不到对应的模拟器正式成片", 404)
            if row["state"] != "published" or not row["sources_cleaned"] or (
                row["error_code"] and row["error_code"] != "degraded_from_merge"
            ):
                raise BridgeError("segment_unfinished", "只有已完成合卷核验并清源的正式成片可安排")
            if not allow_aborted and row["kind"] != "normal":
                raise BridgeError("segment_unfinished", "只有正常成片可单独手动安排")
            if (not row["recording_root"] or not row["recording_directory"]
                    or row["session_root"] != row["recording_root"]
                    or row["room_id"] != row["session_room"]
                    or row["anchor_uid"] != row["session_uid"]):
                raise BridgeError("invalid_path", "模拟器成片与场次目录登记不符")
        root, directory = Path(row["recording_root"]), Path(row["recording_directory"])
        suffix = "-中断" if row["kind"] == "aborted" else ""
        expected = directory / f"{int(volume_index):03d}{suffix}.mp4"
        if (directory.parent.parent != root or not recording_archive.stable(root)
                or not recording_archive.stable(directory)
                or row["file_name"] != expected.name
                or row["file_path"] != str(expected)):
            raise BridgeError("invalid_path", "模拟器成片路径与场次登记不符")
        if not recording_archive.root_available(root):
            raise BridgeError("file_busy", "原录像盘暂不可用", 503)
        file = file_snapshot(str(expected), directory)
        if not row["file_identity"] or [file["device"], file["file_id"], file["size"], file["mtime_ns"]] != json.loads(row["file_identity"]):
            raise BridgeError("segment_changed", "模拟器成片文件已被替换或变化，请核对")
        asset = {
            "asset_kind": "simulator",
            "target_id": target_id,
            "session_key": session_key,
            "volume_index": int(volume_index),
            "session_index": int(volume_index),
            "interrupted": row["kind"] == "aborted",
            "contains_interrupted": bool(row["contains_interrupted"]),
            "degraded_from_merge": bool(row["degraded_from_merge"]),
            "file": file,
            "quality_flags": json.loads(row["quality_flags_json"] or "[]"),
            "recording_root": str(root),
            "asset_root": str(directory),
        }
        return dict(row), asset

    def session_simulator_volume(self, target_id, session_key, volume_index):
        return self.current_simulator_volume(target_id, session_key, volume_index, allow_aborted=True)[1]

    def playable_simulator_volume_path(self, target_id, session_key, volume_index) -> Path:
        """核验模拟器正式成片或已落盘待核对原片归属与 4 元身份一致，供只读回看。"""
        from . import recording_review
        with self.store.ledger.read_snapshot() as db:
            row = db.execute(
                """SELECT v.*, r.recording_root AS session_root, r.recording_directory,
                          r.room_id AS session_room, r.anchor_uid AS session_uid
                   FROM simulator_volumes v
                   JOIN recording_sessions r ON r.target_id=v.target_id AND r.session_key=v.session_key
                   WHERE v.target_id=? AND v.session_key=? AND v.volume_index=?""",
                (target_id, session_key, volume_index),
            ).fetchone()
        if (not row or row["state"] not in ("published", "review_saved")
                or not row["recording_root"] or not row["recording_directory"]
                or row["session_root"] != row["recording_root"]
                or row["room_id"] != row["session_room"]
                or row["anchor_uid"] != row["session_uid"]):
            raise BridgeError("segment_changed", "模拟器成片尚未发布或归属不符，不能打开", 409)
        root, directory = Path(row["recording_root"]), Path(row["recording_directory"])
        if row["kind"] == "review" or row["state"] == "review_saved":
            expected = recording_review.destination(directory, int(volume_index))
        else:
            suffix = "-中断" if row["kind"] == "aborted" else ""
            expected = directory / f"{int(volume_index):03d}{suffix}.mp4"
        if (directory.parent.parent != root or not recording_archive.stable(root)
                or not recording_archive.stable(directory)
                or not recording_archive.stable(expected)
                or row["file_path"] != str(expected)):
            raise BridgeError("segment_changed", "模拟器成片路径与场次登记不符，不能打开", 409)
        if not row["file_identity"] or recording_archive.identity(expected) != json.loads(row["file_identity"]):
            raise BridgeError("segment_changed", "模拟器成片缺失或身份已变化，不能打开", 409)
        return expected

    def playable_segment_path(self, job, index) -> Path:
        """核验录中暂存分段（尚未清源）或已发布卷文件，供本机只读侧栏预览。"""
        from . import segment_checks
        with self.store.ledger.read_snapshot() as db:
            row = segment_checks.get(db, (job, index))
        if not row:
            raise BridgeError("segment_not_found", "找不到对应的模拟器分段", 404)
        if row["archive_state"] in ("published", "review_saved") and row.get("volume_index"):
            return self.playable_simulator_volume_path(row["target_id"], row["session_key"], int(row["volume_index"]))
        root = Path(row["recording_root"] or "")
        if not root.is_absolute() or not recording_archive.stable(root):
            raise BridgeError("segment_changed", "录像根目录不可用", 409)
        decoded = json.loads(row["decoded"] or "{}") if row.get("decoded") else {}
        cand_path = decoded.get("file_path") or row.get("raw_path")
        expected_id = decoded.get("identity") or (json.loads(row["source_id"]) if row.get("source_id") else None)
        if not cand_path:
            raise BridgeError("segment_changed", "分段文件尚不可用", 409)
        path = Path(cand_path)
        try:
            if not path.is_relative_to(root) or not recording_archive.stable(path) or not path.is_file():
                raise ValueError()
            if expected_id and recording_archive.identity(path) != expected_id:
                raise ValueError()
        except (OSError, ValueError, RuntimeError):
            raise BridgeError("segment_changed", "录中暂存分段已清理或文件已变化，不能打开", 409) from None
        return path

    def current_origin_volume(self, target_id, session_key, volume_index):
        with self.store.ledger.read_snapshot() as db:
            row = db.execute("""SELECT v.*, s.directory, s.room_id AS s_room, s.anchor_uid AS s_uid,
                s.recording_root AS s_root, s.actual_resolution,
                r.recording_root AS session_root, r.recording_directory, r.title AS room_title,
                t.nickname, t.raw AS target_raw
                FROM origin_stream_volumes v
                JOIN origin_stream_sessions s ON s.target_id=v.target_id AND s.session_key=v.session_key
                LEFT JOIN recording_sessions r ON r.target_id=v.target_id AND r.session_key=v.session_key
                LEFT JOIN targets t ON t.id=v.target_id
                WHERE v.target_id=? AND v.session_key=? AND v.volume_index=?""",
                (target_id, session_key, volume_index)).fetchone()
            if not row:
                raise BridgeError("segment_not_found", "找不到对应的原始流分卷", 404)
            if row["state"] != "published" or not row["sources_cleaned"] or row["error_code"]:
                raise BridgeError("segment_unfinished", "只有已完成核验并清源的正式原始流分卷可安排")
            if (not row["recording_root"] or not row["directory"]
                    or row["s_root"] != row["recording_root"]
                    or (row["session_root"] and row["session_root"] != row["recording_root"])
                    or (row["recording_directory"] and row["recording_directory"] != row["directory"])
                    or row["room_id"] != row["s_room"] or row["anchor_uid"] != row["s_uid"]):
                raise BridgeError("invalid_path", "原始流分卷与场次目录登记不符")
        root, directory = Path(row["recording_root"]), Path(row["directory"])
        expected = directory / "原始流" / f"{int(volume_index):03d}.mp4"
        if (directory.parent.parent != root or not recording_archive.stable(root)
                or not recording_archive.stable(directory)
                or row["file_name"] != f"{int(volume_index):03d}.mp4"
                or row["file_path"] != str(expected)):
            raise BridgeError("invalid_path", "原始流分卷路径与场次登记不符")
        if not recording_archive.root_available(root):
            raise BridgeError("file_busy", "原录像盘暂不可用", 503)
        file = file_snapshot(str(expected), directory)
        if not row["file_identity"] or [file["device"], file["file_id"], file["size"], file["mtime_ns"]] != json.loads(row["file_identity"]):
            raise BridgeError("segment_changed", "原始流分卷文件已被替换或变化，请核对")
        asset = {
            "asset_kind": "origin_stream",
            "target_id": target_id,
            "session_key": session_key,
            "volume_index": int(volume_index),
            "file": file,
            "quality_flags": [],
            "recording_root": str(root),
            "asset_root": str(directory),
        }
        return dict(row), asset

    def session_origin_volume(self, target_id, session_key, volume_index):
        return self.current_origin_volume(target_id, session_key, volume_index)[1]

    def playable_origin_volume_path(self, target_id, session_key, volume_index) -> Path:
        """核验原始流分卷已发布且归属与文件印记一致，用于本机只读回放（允许带清源告警）。"""
        with self.store.ledger.read_snapshot() as db:
            row = db.execute("""SELECT v.*, s.directory, s.room_id AS s_room, s.anchor_uid AS s_uid,
                s.recording_root AS s_root
                FROM origin_stream_volumes v
                JOIN origin_stream_sessions s ON s.target_id=v.target_id AND s.session_key=v.session_key
                WHERE v.target_id=? AND v.session_key=? AND v.volume_index=?""",
                (target_id, session_key, volume_index)).fetchone()
        if (not row or row["state"] != "published" or not row["recording_root"] or not row["directory"]
                or row["s_root"] != row["recording_root"]
                or row["room_id"] != row["s_room"] or row["anchor_uid"] != row["s_uid"]):
            raise BridgeError("segment_changed", "原始流分卷尚未发布或归属不符，不能打开")
        root, directory = Path(row["recording_root"]), Path(row["directory"])
        expected = directory / "原始流" / f"{int(volume_index):03d}.mp4"
        if (directory.parent.parent != root or not recording_archive.stable(root)
                or not recording_archive.stable(directory)
                or not recording_archive.stable(expected)
                or row["file_name"] != f"{int(volume_index):03d}.mp4"
                or row["file_path"] != str(expected)):
            raise BridgeError("segment_changed", "原始流分卷路径与场次登记不符，不能打开")
        if not row["file_identity"] or recording_archive.identity(expected) != json.loads(row["file_identity"]):
            raise BridgeError("segment_changed", "原始流分卷缺失或身份已变化，不能打开")
        return expected

    def asset_clip(self, asset_kind, part):
        if asset_kind == "origin_stream":
            return self.session_origin_volume(*part)
        return self.current_simulator_volume(*part)[1]

    async def context(self, target_id, session_key, volume_index, revise=None):
        self.require_writable()
        row, clip = await asyncio.to_thread(self.current_simulator_volume, target_id, session_key, volume_index)
        deployment = await asyncio.to_thread(self.expected_deployment)
        records = await asyncio.to_thread(self.store.for_simulator_volumes, [(target_id, session_key, volume_index)])
        original = self.original(records, deployment, revise)
        await self.core.binding(deployment)
        accounts = await self.core.accounts(deployment)
        saved = json.loads(original["frozen"]) if original else None
        if saved:
            accounts = [a for a in accounts if (a["id"], a["remote_user_id"]) == (
                original["account_id"], saved["account"]["remote_user_id"]
            )]
            self.check_revision_source(original, saved, clip)
        filename = Path(clip["file"]["path"]).name
        room_title = (row.get("room_title") or "").strip()
        anchor = (row.get("nickname") or "").strip() or row.get("anchor_uid") or ""
        default_title = f"{anchor}｜{Path(filename).stem}" if anchor else Path(filename).stem
        defaults = saved["parameters"] if saved else {
            "title": default_title, "description": room_title, "tags": [t for t in ("直播回放", anchor) if t],
            "source": "转载", "copyright": 2, "publish_mode": "self_only",
        }
        account_id = original["account_id"] if original else None
        if not original:
            setting = await asyncio.to_thread(
                self.store.ledger.row, "SELECT binding FROM posting_settings WHERE target_id=?", (target_id,)
            )
            if setting and setting["binding"]:
                saved_binding = json.loads(setting["binding"])
                defaults["category_id"] = saved_binding["category_id"]
                if saved_binding["deployment"] == deployment and any(a["id"] == saved_binding["account"]["id"]
                    and a["remote_user_id"] == saved_binding["account"]["remote_user_id"] for a in accounts):
                    account_id = saved_binding["account"]["id"]
        return {"deployment": deployment, "accounts": accounts, "filename": filename,
                "duration_sec": row["duration_sec"], "quality_flags": clip["quality_flags"],
                "saved_offline_tail": False,
                "defaults": defaults, "account_id": account_id}

    @staticmethod
    def original(records, deployment, revise):
        if any(r["auto_target"] or r["session_attached"] for r in records):
            raise BridgeError("arrangement_conflict", "该切片已有整场安排，请查看原单")
        if revise:
            original = next((r for r in records if r["id"] == revise and r["rejected"]
                             and r["deployment"] == deployment), None)
            if original is None or len(records) != 1:
                raise BridgeError("revision_forbidden", "原单已变化或未明确拒绝，请查看原单")
            return original
        if records:
            raise BridgeError("arrangement_conflict", "该切片已有投稿安排，请查看原安排")
        return None

    def check_revision_source(self, original, saved, clip):
        if original["problem_code"] == "preview_expired" and (
            saved["recording_root"] != clip["recording_root"] or saved["asset_root"] != clip["asset_root"]
            or saved["clips"][0]["file"] != clip["file"]
        ):
            raise BridgeError("segment_changed", "原安排的录像已变化，请核对")

    async def origin_context(self, target_id, session_key, volume_index, revise=None):
        self.require_writable()
        row, clip = await asyncio.to_thread(self.current_origin_volume, target_id, session_key, volume_index)
        deployment = await asyncio.to_thread(self.expected_deployment)
        records = await asyncio.to_thread(self.store.for_origin_volumes, [(target_id, session_key, volume_index)])
        original = self.original(records, deployment, revise)
        await self.core.binding(deployment)
        accounts = await self.core.accounts(deployment)
        saved = json.loads(original["frozen"]) if original else None
        if saved:
            accounts = [a for a in accounts if (a["id"], a["remote_user_id"]) == (
                original["account_id"], saved["account"]["remote_user_id"]
            )]
            self.check_revision_source(original, saved, clip)
        filename = f"原始流-{int(volume_index):03d}.mp4"
        anchor = (row.get("nickname") or "").strip() or row.get("anchor_uid") or ""
        room_title = (row.get("room_title") or "").strip()
        default_title = f"{anchor}｜原始流-{int(volume_index):03d}" if anchor else f"原始流-{int(volume_index):03d}"
        defaults = saved["parameters"] if saved else {
            "title": default_title, "description": room_title, "tags": [t for t in ("直播回放", anchor) if t],
            "source": "转载", "copyright": 2, "publish_mode": "self_only",
        }
        account_id = original["account_id"] if original else None
        if not original:
            setting = await asyncio.to_thread(self.store.ledger.row,
                "SELECT binding FROM posting_settings WHERE target_id=?", (target_id,))
            if setting and setting["binding"]:
                saved_binding = json.loads(setting["binding"])
                defaults["category_id"] = saved_binding["category_id"]
                if saved_binding["deployment"] == deployment and any(a["id"] == saved_binding["account"]["id"]
                    and a["remote_user_id"] == saved_binding["account"]["remote_user_id"] for a in accounts):
                    account_id = saved_binding["account"]["id"]
        return {"deployment": deployment, "accounts": accounts, "filename": filename,
                "duration_sec": row["duration_sec"], "quality_flags": [],
                "saved_offline_tail": False,
                "defaults": defaults, "account_id": account_id}

    def draft(self, asset_kind, part, deployment, frozen, revise, ticket):
        root = Path(frozen["asset_root"])
        akey = draft_asset_key(asset_kind, part)
        account = frozen["account"]["id"]
        ref = (asset_kind, *part)
        # 阶段 1：事务外校验预览门票、读取 MP4 文件印记与多草稿 YAML 属主，绝不在写锁内打开视频或读盘。
        self.require_current(ticket)
        clip = self.asset_clip(asset_kind, part)
        if clip != frozen["clips"][0]:
            raise BridgeError("segment_changed", "录像已变化，请重新打开安排窗口")
        number = int(clip["volume_index"])
        with self.store.ledger.read_snapshot() as db:
            snap_drafts = list(db.execute("""SELECT * FROM upload_drafts WHERE asset_kind=? AND asset_key=?
                AND deployment=? ORDER BY (config_version IS NOT NULL) DESC,rowid""", (asset_kind, akey, deployment)))
        disk_owner = None
        disk_version = None
        disk_conflict = False
        if len(snap_drafts) > 1:
            path = manifest_path(root, number, kind=asset_kind)
            try:
                content = read_yaml(path)
                disk_owner = yaml.safe_load(content)["work"]["id"]
                disk_version = version(content)
            except FileNotFoundError:
                pass
            except (yaml.YAMLError, TypeError, KeyError):
                disk_conflict = True
        # 阶段 2：短写事务内仅做库内原子核对与作品编号登记。
        with self.store.ledger.transaction() as db:
            self.require_current(ticket)
            records = for_assets(db, [ref])
            original = self.original(records, deployment, revise)
            self.store.assert_asset_unchanged_in_db(db, clip)
            work_id, revision = str(uuid4()), None
            if original:
                saved = json.loads(original["frozen"])
                if (account, frozen["account"]["remote_user_id"]) != (
                    original["account_id"], saved["account"]["remote_user_id"]
                ):
                    raise BridgeError("invalid_account", "请使用原安排的账号和 MID")
                self.check_revision_source(original, saved, clip)
                work_id, revision = original["work_id"], original["config_version"]
            drafts = list(db.execute("""SELECT * FROM upload_drafts WHERE asset_kind=? AND asset_key=?
                AND deployment=? ORDER BY (config_version IS NOT NULL) DESC,rowid""", (asset_kind, akey, deployment)))
            if len(drafts) > 1:
                if disk_conflict:
                    raise BridgeError("version_conflict", "现有作品 YAML 的归属待核对")
                if disk_owner is not None:
                    drafts = [d for d in drafts if d["work_id"] == disk_owner]
                    drafts.sort(key=lambda d: d["config_version"] != disk_version)
                    if not drafts:
                        raise BridgeError("version_conflict", "现有作品 YAML 的归属待核对")
            if drafts:
                row = drafts[0]
                if original and row["work_id"] != work_id:
                    raise BridgeError("version_conflict", "草稿与原安排的作品不同")
                work_id, revision = row["work_id"], row["config_version"]
            else:
                # 首次写盘前持久化作品编号。即使写完文件后提交失败，仍能核对重试。
                db.execute("INSERT INTO upload_drafts VALUES (?,?,?,?,?,?)",
                           (asset_kind, akey, deployment, account, work_id, revision))
        # 阶段 3：写事务外生成清单并执行 fsync 落盘。
        self.require_writable()
        self.require_current(ticket)
        manifest = manifest_for(root, work_id, frozen)
        path, revision = save_manifest(root, manifest, revision, segment=number, kind=asset_kind)
        # 阶段 4：短写事务内核对仍为当前有效预览且无新增冲突后登记最新版本号。
        with self.store.ledger.transaction() as db:
            self.require_writable()
            self.require_current(ticket)
            self.original(for_assets(db, [ref]), deployment, revise)
            db.execute("DELETE FROM upload_drafts WHERE asset_kind=? AND asset_key=? AND deployment=?",
                       (asset_kind, akey, deployment))
            db.execute("INSERT INTO upload_drafts VALUES (?,?,?,?,?,?)",
                       (asset_kind, akey, deployment, account, work_id, revision))
        return work_id, path, revision, manifest

    def begin_preview(self, asset_kind, part, deployment):
        now = time.monotonic()
        self.previews = {k: p for k, p in self.previews.items() if p["expires"] > now}
        for prior in self.previews.values():
            if prior.get("asset_kind", "simulator") == asset_kind and prior["part"] == part and prior["deployment"] == deployment:
                prior["current"] = False
        if len(self.previews) >= 256:
            self.previews.pop(next(iter(self.previews)))
        ticket = str(uuid4())
        self.previews[ticket] = dict(asset_kind=asset_kind, part=part, deployment=deployment, current=True, expires=now+600)
        return ticket

    def require_current(self, key):
        if not self.ticket(key)["current"]:
            raise BridgeError("version_conflict", "该录像已有更新的预览，请使用最近一次预览")

    def _check_preview(self, asset_kind, part, deployment, revise, account_id, work_id, revision):
        ref = (asset_kind, *part)
        with self.store.ledger.read_snapshot() as db:
            self.original(for_assets(db, [ref]), deployment, revise)
            self.store.check_draft(db, asset_kind, part, deployment, account_id, work_id, revision)

    async def _preview_asset(self, asset_kind, part, deployment, account, params, revise=None):
        self.require_writable()
        if not params["title"] or any(not tag or "," in tag for tag in params["tags"]):
            raise BridgeError("invalid_metadata", "请填写标题和有效标签", 422)
        if (params["copyright"] == 2) != bool(params["source"]):
            raise BridgeError("invalid_metadata", "转载需填写来源，自制请留空", 422)
        ticket = self.begin_preview(asset_kind, part, deployment)
        await asyncio.to_thread(self.expected_deployment, deployment)
        self.require_current(ticket)
        account = await self.core.check_account(deployment, account)
        clip = await asyncio.to_thread(self.asset_clip, asset_kind, part)
        frozen = {k: clip[k] for k in ("recording_root", "asset_root")} | {
            "clips": [clip], "account": account, "parameters": params}
        try:
            work_id, path, revision, manifest = await asyncio.to_thread(
                self.draft, asset_kind, part, deployment, frozen, revise, ticket
            )
        except OSError:
            raise BridgeError("manifest_write", "无法保存作品 YAML", 503) from None
        data = await self.core.preview(
            deployment,
            {"manifest_path": path, "asset_root": frozen["asset_root"], "assets_verified": True},
        )
        self.require_current(ticket)
        await asyncio.to_thread(self._check_preview, asset_kind, part, deployment, revise, account["id"], work_id, revision)
        self.require_current(ticket)
        platform_preview = identifier(data.get("preview_id"))
        warnings = data.get("warnings")
        if (data.get("work_id") != work_id or data.get("config_version") != revision
            or not isinstance(data.get("expires_at"), str) or not isinstance(warnings, list)
            or not all(isinstance(w, str) for w in warnings) or not self.matches_preview(data.get("manifest"), manifest)):
            raise protocol()
        ext_ref = (f"origin:{part[0]}:{part[1]}:{part[2]}" if asset_kind == "origin_stream"
                   else f"sim:{part[0]}:{part[1]}:{part[2]}")
        self.previews[ticket].update({
            "work_id": work_id,
            "path": path, "version": revision, "frozen": frozen, "revise": revise,
            "request": {"preview_id": platform_preview, "execution": {"type": "immediate"},
                        "source": {"application": "mumu", "kind": "manual", "external_reference": ext_ref[:200]}},
        })
        return {"ticket": ticket, "expires_at": data["expires_at"], "warnings": warnings,
                "work": data["manifest"]["work"], "video": data["manifest"]["assets"]["videos"][0]["path"],
                "options": data["manifest"]["upload_units"][0]["targets"][0]["options"],
                "account": account, "quality_flags": clip["quality_flags"],
                "media_url": f"/api/uploads/preview/{ticket}/media"}

    async def preview(self, target_id, session_key, volume_index, deployment, account, params, revise=None):
        return await self._preview_asset("simulator", (target_id, session_key, volume_index),
                                         deployment, account, params, revise=revise)

    async def origin_preview(self, target_id, session_key, volume_index, deployment, account, params, revise=None):
        return await self._preview_asset("origin_stream", (target_id, session_key, volume_index),
                                         deployment, account, params, revise=revise)

    @staticmethod
    def matches_preview(actual, expected):
        try:
            unit, = actual["upload_units"]
            target, = unit["targets"]
            video, = actual["assets"]["videos"]
            original = expected["upload_units"][0]
            return (
                actual["version"] == 1
                and all(actual["work"][k] == v for k, v in expected["work"].items())
                and all(video[k] == v for k, v in expected["assets"]["videos"][0].items())
                and all(unit[k] == original[k] for k in ("id", "mode", "videos"))
                and all(target[k] == original["targets"][0][k] for k in ("platform", "account", "enabled"))
                and all(target["options"][k] == v for k, v in original["targets"][0]["options"].items())
            )
        except (KeyError, TypeError, ValueError):
            return False

    def ticket(self, key):
        preview = self.previews.get(key)
        if not preview or preview["expires"] <= time.monotonic():
            raise BridgeError("stale_preview", "预览已失效，请重新预览")
        return preview

    def preview_media(self, key):
        preview = self.ticket(key)
        self.require_current(key)
        clip = self.asset_clip(preview.get("asset_kind", "simulator"), preview["part"])
        if clip != preview["frozen"]["clips"][0]:
            raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")
        return clip["file"]["path"]

    async def confirm(self, key, quality_confirmed):
        self.require_writable()
        preview = self.ticket(key)
        if record := preview.get("record"):
            return public(await asyncio.to_thread(self.store.get, record))
        frozen = preview["frozen"]
        await asyncio.to_thread(self.expected_deployment, preview["deployment"])
        if frozen["clips"][0]["quality_flags"] and not quality_confirmed:
            raise BridgeError("quality_confirmation", "请先核对切片质量提示")
        asset_kind = preview.get("asset_kind", "simulator")
        ref = (asset_kind, *preview["part"])
        original = await asyncio.to_thread(self.store.for_assets, [ref])
        automatic = next((r for r in original if r["auto_target"] or r["session_attached"]), None)
        if automatic:
            return public(automatic)
        registered = next((r for r in original if r["id"] != preview["revise"]), None)
        if registered:
            return public(registered)
        self.require_current(key)
        await self.core.check_account(preview["deployment"], frozen["account"])
        self.require_writable()
        record, created = await asyncio.to_thread(self.store.confirm, preview, self.asset_clip, self.check_version,
                                                 lambda: self.require_current(key))
        preview["record"] = record
        return public(await self.drive(record, replay=True) if created else await asyncio.to_thread(self.store.get, record))

    @staticmethod
    def check_version(path, expected):
        try:
            if version(read_yaml(Path(path))) == expected:
                return
        except FileNotFoundError:
            raise BridgeError("version_conflict", "登记的作品 YAML 已移走") from None
        except OSError as exc:
            raise BridgeError("file_busy","作品 YAML 暂不可读",503) from exc
        raise BridgeError("version_conflict", "作品 YAML 已变化或不可读，请重新预览")

    def preflight(self, row):
        frozen = json.loads(row["frozen"])
        for clip in frozen["clips"]:
            kind = clip.get("asset_kind", "simulator")
            if kind == "origin_stream":
                current = self.session_origin_volume(clip["target_id"], clip["session_key"], clip["volume_index"])
                if (current["recording_root"] != frozen["recording_root"] or current["asset_root"] != frozen["asset_root"]
                        or current["volume_index"] != clip["volume_index"] or current["file"] != clip["file"]):
                    raise BridgeError("segment_changed", f"原始流第 {clip['volume_index']} 卷已变化")
            else:
                current = (self.session_simulator_volume(clip["target_id"], clip["session_key"], clip["volume_index"])
                           if row["auto_target"]
                           else self.current_simulator_volume(clip["target_id"], clip["session_key"], clip["volume_index"])[1])
                if (current["recording_root"] != frozen["recording_root"] or current["asset_root"] != frozen["asset_root"]
                        or current["volume_index"] != clip["volume_index"] or current["file"] != clip["file"]):
                    raise BridgeError("segment_changed", f"模拟器第 {clip['volume_index']} 卷已变化")
        if row["auto_target"]:
            expected_manifest = manifest_path(Path(frozen["asset_root"]), None)
        else:
            first = frozen["clips"][0]
            first_kind = first.get("asset_kind", "simulator")
            number = int(first["volume_index"])
            expected_manifest = manifest_path(Path(frozen["asset_root"]), number, kind=first_kind)
        if str(expected_manifest) != row["manifest_path"]:
            raise BridgeError("invalid_path", "作品 YAML 路径与场次登记不符")
        self.check_version(row["manifest_path"], row["config_version"])

    async def link(self, row, result):
        tasks = result.get("task_ids")
        if (result.get("work_id") != row["work_id"] or result.get("config_version") != row["config_version"]
            or result.get("status") != "accepted" or not isinstance(tasks, list) or len(tasks) != 1):
            raise protocol()
        await asyncio.to_thread(self.store.update, row["id"], task_id=identifier(tasks[0]), problem=None,
                                problem_code=None, retry_at=0)

    async def drive(self, record_id, *, replay=False):
        row = await asyncio.to_thread(self.store.get, record_id)
        if record_id in self.in_flight or row["task_id"] or row["rejected"] or row["stopped"] or not row["request"]:
            return row
        self.in_flight.add(record_id)
        sent_now = False
        expired_unaccepted = False
        try:
            if row["sent"]:
                result = await self.core.result(row)
                if result:
                    await self.link(row, result)
                    return await asyncio.to_thread(self.store.get, record_id)
                if row["auto_target"] or not replay:
                    raise BridgeError("submission_not_found", "暂未查到原任务，请核对原安排")
            if not replay:
                return row
            self.require_writable()
            await asyncio.to_thread(self.expected_deployment, row["deployment"])
            await self.core.check_account(row["deployment"], json.loads(row["frozen"])["account"])
            await asyncio.to_thread(self.preflight, row)
            self.require_writable()
            if await asyncio.to_thread(self.store.mark_sent, row, self.asset_clip):
                sent_now = True
                try:
                    receipt = await self.core.submit(row)
                except BridgeError as exc:
                    if not (row["sent"] and not row["auto_target"]
                            and exc.status == 409 and exc.code == "preview_expired"):
                        raise
                    # 已查回为空并重放原请求。再查一次，优先关联可能在此期间写入的回执。
                    receipt = await self.core.result(row)
                    if receipt is None:
                        expired_unaccepted = True
                        raise
                await self.link(row, receipt)
        except OSError as exc:
            await asyncio.to_thread(self.store.update, record_id,problem=str(exc),problem_code="file_busy",
                                    retry_at=time.time()+15)
        except BridgeError as exc:
            rejected = expired_unaccepted or (
                not row["sent"] and ((not sent_now and exc.code in {
                    "invalid_account", "version_conflict", "segment_changed", "segment_file_unavailable", "invalid_path",
                }) or (sent_now and exc.code in DEFINITE_REJECTIONS and 400 <= exc.status < 500))
            )
            if exc.code != "posting_stopped":
                await asyncio.to_thread(self.store.update, record_id, rejected=int(rejected),
                                        problem=exc.message, problem_code=exc.code, retry_at=time.time() + 5)
        finally:
            self.in_flight.discard(record_id)
        return await asyncio.to_thread(self.store.get, record_id)

    async def detail(self, record_id):
        row = await self.drive(record_id)
        if not row["task_id"]:
            return public(row)
        try:
            task = await self.core.task(row["deployment"], row["task_id"])
            status = task.get("status")
            if (task.get("id") != row["task_id"] or task.get("work_id") != row["work_id"]
                or not isinstance(status, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,47}", status)):
                raise protocol()
            await asyncio.to_thread(self.store.update, record_id, observed=status)
            row["observed"] = status
        except BridgeError as exc:
            row["problem"] = exc.message
        return public(row)
