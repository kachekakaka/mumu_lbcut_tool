"""本场游客、达标补录与独立榜单异常。合成字段和时钟不包含个人样本。"""
from contextlib import closing
import asyncio
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.companion import parser, rank_health
from src.companion.archive_writer import CompanionArchiveWriter, MESSAGES_FILE, META_FILE
from src.companion.manager import _SessionRunner
from src.companion.message_log import ALL_EVENT_TYPES, message_key
from src.companion.visitor_archive import advance
from src.companion.visitors import (
    MILESTONES, VISITORS, account, as_profile, book_path, connect, observe, profile_for, valid_name,
)
from test_companion_capture import _capture_env
from test_companion_rooms_api import _msg, _rank_row, _rank_snapshot, rank_room


TOKEN = "1" * 32


def varint(value):
    return bytes([value]) if value < 128 else bytes([value % 128 + 128]) + varint(value >> 7)


def field(index, value):
    if type(value) is int:
        return varint(index * 8) + varint(value)
    data = value.encode() if isinstance(value, str) else value
    return varint(index * 8 + 2) + varint(len(data)) + data


def milestone(*, user=None, number="113", pattern=parser.MILESTONE_PATTERN, room=7100, key=parser.MILESTONE_KEY):
    if user is None:
        user = (field(1, 123) + field(46, "sec") + field(73, "w") + field(3, "美*好") +
                field(23, field(6, 36)) + field(24, field(1, field(2, 8) + field(6, "9001"))))
    display = (field(1, key) + field(2, pattern) + field(4, field(21, field(1, user))) +
               field(4, field(11, number)))
    raw = SimpleNamespace(method="WebcastRoomMessage", msg_id=200,
                          payload=field(1, field(3, room) + field(8, display)))
    return parser.parse_webcast_message(raw, room_id="7100", received_at=200, anchor_uid="9001")


def test_wire_milestone_and_anchor_specific_grades():
    hit = milestone()
    assert hit["event_type"] == "thousand_milestone" and hit["detail"] == {"milestone_no": "113"}
    who = hit["sender"]
    assert (who["uid"], who["fans_club_level"], who["pay_grade_level"]) == ("123", 8, 36)
    for args in (dict(user=b""), dict(user=field(1, 111111) + field(46, "＊＊")), dict(room=7101),
                 dict(key="other"), dict(pattern=parser.MILESTONE_PATTERN + "！"),
                 *(dict(number=n) for n in ["", "0", "01", "１２", "-1", "1.", " 1", "1\n"])):
        assert milestone(**args) is None
    ghost = milestone(user=field(1, 111111) + field(73, "w") + field(66, 2) + field(71, 1))["sender"]
    assert ghost["id_placeholder"] and ghost["hidden"] and ghost["mystery_man"] == 2
    user = field(1028, "123") + field(23, field(6, "41")) + field(24, field(1, field(2, 10) + field(6, 77)))
    for anchor in (None, "9001"):
        raw = parser._extract_user(None, user, anchor)
        assert raw["uid"] == "123" and raw["pay_grade_level"] == 41 and "fans_club_level" not in raw
    data = dict(id_str="123", pay_grade={"level": "40"}, user_fans_club_status=2,
                fans_club={"data": {"anchor_id": "9001", "level": 14}}, nickname="BB皇", mystery_man=1)
    entry = parser._rank_entry(dict(user=data, is_hidden=True), source="audience34", online=None, anchor_uid="9001")
    assert entry["hidden"] and valid_name(entry) == "BB皇"
    assert (entry["pay_grade_level"], entry["fans_club_level"]) == (40, 14)
    assert "pay_grade_level" not in parser._rank_entry({"user_info": {"level": 48}}, source="thousand", online=True)


def test_explicit_mystery_and_anonymous_flags_block_arbitrary_aliases_while_allowing_rank_hidden(tmp_path):
    # 任意非常规前缀马甲配合 mystery_man=2 / True 或 is_anonymous=True 绝不能进入真实 nickname
    for bad_user in (
        dict(uid="301", sec_uid="sec301", nickname="奇特马甲", mystery_man=2),
        dict(uid="302", sec_uid="sec302", nickname="布尔神秘", mystery_man=True),
        dict(uid="303", sec_uid="sec303", nickname="匿名风筝", mystery_man=1, is_anonymous=True),
        dict(uid="111111", nickname="dou2171743", mystery_man=1, hidden=False, id_placeholder=True),
    ):
        assert valid_name(bad_user) is None

    # 仅带 rank_hidden=True（row.is_hidden=True、mystery_man=1、is_anonymous=False）的普通明文观众照常保留真名
    rank_hid = dict(uid="304", sec_uid="sec304", nickname="明文榜隐", mystery_man=1,
                    is_anonymous=False, rank_hidden=True, hidden=True)
    assert valid_name(rank_hid) == "明文榜隐"

    with closing(connect(book_path(tmp_path, TOKEN))) as db:
        # 真神秘人带着非常规马甲与有效账号进入游客库：display_name 保留现场马甲，nickname 保持 None
        observe(db, dict(uid="401", sec_uid="sec401", webcast_uid="w401", nickname="非常规神秘甲",
                         mystery_man=2, hidden=True), 10, "999")
        p401 = profile_for(db, dict(uid="401"))
        assert p401["display_name"] == "非常规神秘甲" and p401["nickname"] is None
        # 脱皮后露出真名，再穿上另一款非常规马甲：真名写入且不被后续马甲覆盖
        observe(db, dict(uid="401", sec_uid="sec401", webcast_uid="w401", nickname="张三真名",
                         mystery_man=1, hidden=False), 20, "999")
        observe(db, dict(uid="401", sec_uid="sec401", webcast_uid="w401", nickname="第二款神秘甲",
                         mystery_man=2, hidden=True), 30, "999")
        p401_after = profile_for(db, dict(uid="401"))
        assert p401_after["display_name"] == "第二款神秘甲" and p401_after["nickname"] == "张三真名"

        # 匿名用户（is_anonymous=True, mystery_man=1）同样不污染 nickname
        observe(db, dict(uid="402", sec_uid="sec402", nickname="匿名风筝",
                         mystery_man=1, is_anonymous=True, hidden=True), 15, "999")
        p402 = profile_for(db, dict(uid="402"))
        assert p402["display_name"] == "匿名风筝" and p402["nickname"] is None

        # rank_hidden 普通明文观众真名照常入档
        observe(db, rank_hid, 16, "999")
        p304 = profile_for(db, dict(uid="304"))
        assert p304["display_name"] == "明文榜隐" and p304["nickname"] == "明文榜隐"


def test_dual_names_alias_rules_and_t57_keys():
    for name in ["", "  ", "*", "＊＊＊＊", "混*＊排", "🗽***", "神秘人", "神秘人六阶", "神秘人707848", "匿名用户"]:
        assert not valid_name({"nickname": name})
    for name in ["BB皇", "dou1229", "一*一", "007", "神秘人八阶"]:
        assert valid_name({"nickname": " " + name + " "}) == name
    for flag in [dict(hidden=True), dict(mystery_man=2), dict(uid="111111"), dict(id_placeholder=True)]:
        assert not valid_name(dict(nickname="dou2171743", **flag))
    for bad in (True, False, "0", 0, "-1", 111111, "＊*＊", "  "):
        assert not account(bad)
    assert [message_key(t, "3") for t in ALL_EVENT_TYPES] == list(range(48, 48 + len(ALL_EVENT_TYPES)))
    for mid in ("03", "0", "３", "", 1, None):
        assert message_key("chat", mid) is None


def test_identity_join_conflicts_and_missing_fields(tmp_path):
    with closing(connect(book_path(tmp_path, TOKEN))) as db:
        assert db.execute("PRAGMA max_page_count").fetchone()[0] == 65536
        for user in (dict(uid="9001"), dict(uid="111111", webcast_uid="only"), dict(uid="x")):
            observe(db, user, 1, "9001")
        observe(db, dict(uid="100", nickname="张三", pay_grade_level=34), 10, "9001")
        observe(db, dict(sec_uid="s", fans_club_level=15), 8, "9001")
        observe(db, dict(uid="100", sec_uid="s", webcast_uid="w", nickname="神秘人六阶",
                         hidden=True, mystery_man=2), 12, "9001")
        observe(db, dict(uid="100", nickname="旧名", pay_grade_level=7), 9, "9001")
        observe(db, dict(uid="100", fans_club_level=16), 13, "9001")
        p = as_profile(db.execute("SELECT * FROM visitor").fetchone())
        assert db.execute("SELECT count(*) FROM visitor").fetchone()[0] == 1
        assert (p["nickname"], p["display_name"], p["pay_grade_level"], p["fans_club_level"]) == ("张三", "神秘人六阶", 34, 16)
        assert profile_for(db, dict(webcast_uid="w")) == p
        observe(db, dict(uid="200", sec_uid="b", webcast_uid="w", nickname="李四"), 14, "9001")
        assert profile_for(db, dict(webcast_uid="w")) == {"wconflict": True}
        assert profile_for(db, dict(uid="200"))["nickname"] == "李四"
        observe(db, dict(uid="100", sec_uid="b", nickname="串名"), 15, "9001")
        assert profile_for(db, dict(uid="100")) == {"conflict": True}
        assert not db.execute("SELECT 1 FROM visitor WHERE nickname='串名'").fetchone()


def _event(uid, wuid, ts, number="113", nick="神秘人六阶"):
    rec = _msg("thousand_milestone", ts, uid=uid, nick=nick, detail=dict(milestone_no=number))
    rec["sender"]["webcast_uid"] = wuid
    return rec


def persist(writer, tmp_path, final=False, token=TOKEN):
    info = advance(writer.directory, tmp_path / "data", token, "u6", "7100", final=final)
    writer.extra_meta.update(info)
    writer.write_meta(state="finished" if final else "collecting")
    return info


def test_cold_rank_and_visitors_no_message_reads_incremental_and_http_history(rank_room, tmp_path, monkeypatch):
    writer, get = rank_room()
    hit = _event("101", "w1", 1010)
    writer.append_messages([_msg("chat", 1005, uid="101", nick="张三"), hit, dict(hit, received_at=1011),
                            _event("102", "w2", 1012), _event(None, "w3", 1013, "115")])
    info = persist(writer, tmp_path)
    assert info["visitor_count"] == 2 and info["milestone_count"] == 4
    root = writer.directory
    original = Path.open
    reads = []
    def tracked(path, *args, **kw):
        if path.suffix == ".jsonl":
            reads.append(path.name)
        return original(path, *args, **kw)
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", tracked)
        data = get("ranks/thousand")
        assert data["timeline"] == [] and data["snapshot"] is None
        assert [row["milestone_no"] for row in data["supplements"]] == ["113", "113", "115"]
        assert all(row["online"] is row["score"] is row["rank"] is None for row in data["supplements"])
        assert data["supplements"][0]["nickname"] == "张三"
        assert get("visitors", limit=1, offset=1)["items"][0]["uid"] == "102"
        assert get("ranks/audience34")["snapshot"] is None
        assert MESSAGES_FILE not in reads
        reads.clear()
        get("ranks/thousand")
        get("visitors")
        assert reads == []
    metrics = get("summary")["metrics"]
    assert (metrics["total_messages"], metrics["effective_messages"], metrics["thousand_count"]) == (5, 4, 3)
    assert metrics["thousand_supplement_count"] == 3 and metrics["thousand_online_count"] == 0
    assert get("messages", types="thousand_milestone")["total"] == 3
    _rank_snapshot(writer, [_rank_row("w1", 1, 1234, uid="101", online=True)], source="thousand")
    http = {p: p.read_bytes() for p in root.glob("rank_thousand_*") if p.name != MILESTONES}
    persist(writer, tmp_path, final=True)
    assert get("ranks/thousand", change_seq=1)["supplements"] == []
    assert len(get("ranks/thousand")["supplements"]) == 2
    assert get("summary")["metrics"]["thousand_count"] == 3
    assert all(p.read_bytes() == content for p, content in http.items())
    get("messages")
    with monkeypatch.context() as patch:
        reads.clear()
        patch.setattr(Path, "open", tracked)
        get("summary")
        get("messages")
        get("ranks/thousand")
        assert reads == []


def test_milestone_crash_partial_reopen_same_directory_and_seal_once(rank_room, tmp_path, monkeypatch):
    writer, get = rank_room()
    writer.append_messages([_event("201", "a", 1010)])
    info = persist(writer, tmp_path)
    side = writer.directory / MILESTONES
    with side.open("ab") as tail:
        tail.write(b'{"unfinished":')
    assert len(get("ranks/thousand")["supplements"]) == 1
    assert persist(writer, tmp_path)["milestone_length"] == info["milestone_length"]
    resumed = CompanionArchiveWriter(recording_root=writer.recording_root, room_id="7100", session_key="room:7100",
                                     anchor_uid="u6", web_rid="7100", nickname="榜单主播", started_at=1020,
                                     formal_session_dir=writer.directory.parent)
    assert resumed.directory == writer.directory and resumed.message_count == 1
    resumed.append_messages([_event("202", "b", 1030)])
    persist(resumed, tmp_path, token="2"*32)
    resumed.append_messages([_event("203", "c", 1040)])
    original = os.replace
    published = []
    def crash(src, dst):
        original(src, dst)
        if Path(dst).name == VISITORS:
            published.append(dst)
            raise OSError("模拟改名后掉电")
    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", crash)
        with pytest.raises(OSError):
            persist(resumed, tmp_path, final=True, token="2"*32)
    after = persist(resumed, tmp_path, final=True, token="2"*32)
    assert len(published) == 1 and after["visitors_sealed"] and after["visitor_count"] == 3
    assert len(side.read_bytes().splitlines()) == 3
    assert len(get("ranks/thousand")["supplements"]) == 3
    assert len(get("visitors")["items"]) == 3
    assert persist(resumed, tmp_path, True, "2"*32) == after


def test_cross_bucket_combo_and_fractional_range(rank_room):
    writer, get = rank_room()
    def gift(at, count, end):
        return _msg("gift", at, uid="11", nick="甲", detail=dict(group_id=32, gift_id=5,
                    diamond_count=3, repeat_count=count, repeat_end=end))
    writer.append_messages([gift(1019.8, 4, 0)])
    assert get("messages", q="甲")["total"] == 1
    assert get("summary")["metrics"]["estimated_total_diamonds"] == 12
    writer.append_messages([gift(1020.1, 3, 1), _msg("chat", 1020.05, uid="11", nick="乙")])
    assert [row["seq"] for row in get("messages", q="甲")["items"]] == [1]
    assert get("messages", from_time=1020.05, to_time=1020.1)["total"] == 1
    summary = get("summary")
    assert sum(row["gift_diamonds"] for row in summary["buckets"]) == 9
    assert summary["top_gifters"][0]["estimated_diamonds"] == 9
    assert [r["bucket_start"] for r in summary["buckets"] if r["gift_count"]] == [1020]


def test_real_visitor_busy_releases_both_locks_and_recovers(tmp_path, caplog):
    from src.companion.visitor_archive import WRITE_BATCH
    manager, _, _ = _capture_env(tmp_path)
    now = [1000]
    manager.clock = lambda: now[0]
    runner = _SessionRunner(manager, next(iter(manager._discover_active_targets().values())))
    try:
        runner.writer.append_messages([dict(_msg("chat", 999, uid="101", nick="测试"), room_id="1200")])
        with closing(connect(book_path(tmp_path, runner.token))) as blocker:
            blocker.execute("BEGIN EXCLUSIVE")
            for attempt, delay in enumerate((5, 15, 60, 60), 1):
                runner._persist_summary()
                assert runner._visitor_retry == now[0] + delay and runner._visitor_locks == attempt
                assert not WRITE_BATCH.locked() and not runner.writer.serial._is_owned()
                assert manager.store.row("SELECT retry_at FROM companion_visitor_work")["retry_at"] == now[0]+delay
                now[0] += delay-1
                runner._catch_up()
                assert runner._visitor_locks == attempt
                now[0] += 1
                if attempt == 1:
                    other = tmp_path / "other"
                    other.mkdir()
                    assert advance(other, tmp_path, "c"*32, "10", "20", final=True)["visitors_sealed"]
            assert "主码=5" in caplog.text and "SQLITE_BUSY" in caplog.text
            assert str(tmp_path) not in caplog.text
            blocker.rollback()
        runner._persist_summary()
        assert not runner._visitor_locks and not runner.visitor_error and not runner._visitor_retry
        runner._persist_summary(now[0])
        assert runner.writer.extra_meta["visitors_sealed"] and runner.writer.extra_meta["visitor_count"] == 1
        assert len((runner.writer.directory / VISITORS).read_bytes().splitlines()) == 1
    finally:
        manager.store.close()


@pytest.mark.parametrize("code,expected", [(sqlite3.SQLITE_LOCKED_SHAREDCACHE, True),
                                           (sqlite3.SQLITE_BUSY_SNAPSHOT, True),
                                           (sqlite3.SQLITE_FULL, False), (sqlite3.SQLITE_CORRUPT, False), (None, False)])
def test_visitor_lock_requires_exact_primary_code(code, expected):
    from src.companion.visitor_archive import lock_conflict
    exc = sqlite3.OperationalError("locked")
    exc.sqlite_errorcode = code
    assert lock_conflict(exc) is expected


def test_two_rank_errors_are_independent_even_when_snapshot_does_not_change(tmp_path):
    async def replay():
        manager, _, tx = _capture_env(tmp_path)
        runner = _SessionRunner(manager, next(iter(manager._discover_active_targets().values())))
        try:
            assert await runner._fetch_rank_once("thousand", capture_phase="live")
            for name in ("thousand", "audience34"):
                runner.health.failure(name, name + "_timeout", "超时", manager.clock())
            runner._persist_summary()
            assert await runner._fetch_rank_once("thousand", capture_phase="live")
            assert runner.writer.thousand_changes == 1
            runner._persist_summary()
            assert manager.store.row("SELECT last_error_code FROM companion_sessions")["last_error_code"] == "audience34_timeout"
            assert await runner._fetch_rank_once("audience34", capture_phase="live")
            runner._persist_summary()
            assert manager.store.row("SELECT last_error_code FROM companion_sessions")["last_error_code"] is None
            assert runner.health.sources["thousand"]["failures"] == 1
        finally:
            manager.store.close()
    asyncio.run(replay())


@pytest.mark.parametrize("when,changes,valid", [
    (80, {}, True), (100, {}, True), (122, {}, True), (79.9, {}, False),
    (100, {"broken": 12}, False), (100, {"last_live": 111}, False),
    (100, {"natural": False}, False), (100, {"confirmed": 171}, False),
    (100, {"last_live": None}, False), (100, {"first_end": None}, False),
])
def test_pending_10014_evidence_deadline_and_restart(when, changes, valid):
    health = rank_health.RankHealth()
    obs = dict(natural=True, seq=11, first_end=110, confirmed=140, last_live=79, ended_interval=10, broken=9)
    health.defer("thousand", when, obs, 30)
    health.defer("thousand", when + 5, obs, 30)
    health = rank_health.RankHealth(json.loads(json.dumps(health.sources)))
    assert health.sources["thousand"]["pending"]["deadline"] == when + 70
    assert health.reconcile(obs | changes, 180, 30, closing=True)
    assert health.error()[0] == (None if valid else "thousand_parse_failed")
    assert rank_health.interval_limit(10, 21) == 50
    health.defer("audience34", 10, obs, 30)
    health.success("audience34")
    assert not health.reconcile({}, 90, 30)


def test_all_eight_share_number_and_original_search_keys(rank_room, tmp_path):
    writer, get = rank_room()
    assert get("visitors")["available"] is False
    rows = [_msg(kind, 1020, uid="123", nick="观众", detail={"milestone_no": "120"})
            for kind in ALL_EVENT_TYPES]
    for item in rows:
        item["sender"].update(sec_uid="sec-search", webcast_uid="w-search")
    writer.append_messages(rows + rows)
    persist(writer, tmp_path)
    summary = get("summary")
    assert list(summary["type_counts"].values()) == [1] * len(ALL_EVENT_TYPES)
    assert summary["metrics"]["effective_messages"] == len(ALL_EVENT_TYPES)
    assert summary["metrics"]["total_messages"] == len(ALL_EVENT_TYPES) * 2
    assert get("messages", q="sec-search")["total"] == get("messages", q="w-search")["total"] == len(ALL_EVENT_TYPES)
    assert len(get("ranks/thousand")["supplements"]) == 1


def test_busy_visitor_book_returns_pending_then_recovers(rank_room, tmp_path):
    from src.orchestrator.storage import ControlError
    writer, get = rank_room()
    writer.append_messages([_msg("chat", 1010, uid="101", nick="甲")])
    persist(writer, tmp_path)
    tid = get.reader.list_rooms()["items"][0]["target_id"]
    with closing(connect(book_path(tmp_path / "data", TOKEN))) as db:
        # WAL 模式下普通写事务不阻断读端；仅独占锁会触发 503 并随后恢复。
        db.execute("PRAGMA locking_mode=EXCLUSIVE")
        db.execute("BEGIN EXCLUSIVE")
        db.execute("UPDATE progress SET state=state WHERE id=1")
        with pytest.raises(ControlError) as caught:
            get.reader.get_messages(tid, "7100")
        assert (caught.value.status, caught.value.code) == (503, "room_index_pending")
        db.rollback()
    assert get("messages")["total"] == get("visitors")["total"] == 1


def test_zero_then_reopen_restore_and_torn_side_never_scan_messages(rank_room, tmp_path, monkeypatch):
    writer, get = rank_room()
    info = persist(writer, tmp_path, final=True)
    assert info["visitor_count"] == info["milestone_count"] == 0
    assert (writer.directory / VISITORS).read_bytes() == b""
    assert not (writer.directory / MILESTONES).exists()
    _rank_snapshot(writer, [_rank_row("one", 1, 1234, uid="101", online=True)], source="thousand")
    writer.append_messages([_event("102", "two", 1030)])
    token = "4" * 32
    info = persist(writer, tmp_path, final=True, token=token)
    assert info["visitors_sealed"] and info["visitor_count"] == 2
    book_path(tmp_path / "data", token).unlink()
    side = writer.directory / MILESTONES
    original = Path.open

    def no_messages(path, *args, **kw):
        assert path.name != MESSAGES_FILE
        return original(path, *args, **kw)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", no_messages)
        assert get("visitors")["total"] == 2
        assert get("ranks/thousand")["supplements"][0]["uid"] == "102"
        side.write_bytes(b'{"cut":')
        data = get("ranks/thousand")
        assert data["supplement_pending"] and not data["supplements"]
        assert len(data["snapshot"]["entries"]) == 1
    assert persist(writer, tmp_path, final=True, token=token)["milestone_count"] == 1
    assert len(get("ranks/thousand")["supplements"]) == 1


def test_visitor_lookup_matches_full_value_after_suffix_and_merge(tmp_path):
    with closing(connect(book_path(tmp_path, TOKEN))) as db:
        for i in (1, 2):
            observe(db, dict(sec_uid=f"{i}-common-suffix", webcast_uid=f"{i}-shared-suffix",
                             nickname=f"名称{i}"), 10, "999")
        assert profile_for(db, dict(webcast_uid="1-shared-suffix"))["nickname"] == "名称1"
        assert profile_for(db, dict(sec_uid="2-common-suffix"))["nickname"] == "名称2"
        assert profile_for(db, dict(sec_uid="3-common-suffix")) is None
        assert observe(db, dict(uid="10"), 11, "999") == 1
        assert observe(db, dict(uid="10", sec_uid="1-common-suffix"), 12, "999") == -1


def test_restart_seals_interrupted_generation_only_once(tmp_path, monkeypatch):
    from src.companion.manager import CompanionManager
    manager, tid, _ = _capture_env(tmp_path)
    try:
        runner = _SessionRunner(manager, next(iter(manager._discover_active_targets().values())))
        writer = runner.writer
        writer.append_messages([_msg("chat", 1020, uid="21", nick="甲", room_id=runner.spec.room_id)])
        runner._persist_summary()
        writer.append_messages([_msg("chat", 1021, uid="22", nick="乙", room_id=runner.spec.room_id)])
        assert manager.store.row("SELECT token FROM companion_visitor_work")["token"] == runner.token
        runner.close_resources()
        resumed = CompanionManager(manager.runtime)
        resumed._refresh_archives(set())
        result = manager.store.row("SELECT * FROM companion_sessions WHERE target_id=?", (tid,))
        assert result["state"] == "stopped" and result["message_count"] == 2
        assert result["last_error_code"] == "scheduler_shutdown"
        meta = json.loads((writer.directory / META_FILE).read_text("utf8"))
        assert meta["visitors_sealed"] and meta["visitor_count"] == 2
        assert not book_path(tmp_path, runner.token).exists()
        assert manager.store.row("SELECT 1 FROM companion_visitor_work") is None
        original = (writer.directory / VISITORS).stat()
        CompanionManager(manager.runtime)._refresh_archives(set())
        assert (writer.directory / VISITORS).stat() == original
    finally:
        manager.store.close()


def test_pressure_retains_exact_cursor_and_never_recounts_previous_messages(tmp_path, monkeypatch):
    from src.companion import reader
    path = tmp_path / MESSAGES_FILE
    with path.open("w", encoding="utf8") as out:
        for i in range(5000):
            print(json.dumps(_msg("member", 1000 + i, uid=str(i + 1))), file=out)
    limit = [140000]
    cache = reader._ParsedRoomCache(tmp_path, lambda owner, size: size <= limit[0])
    cache.sync_messages(tmp_path)
    count = cache.collected_count
    assert cache.incomplete and 0 < count < 5000
    offset = cache.messages_offset
    cache.sync_messages(tmp_path)
    assert (cache.messages_offset, cache.collected_count) == (offset, count)
    limit[0] = 4 * 1024**2
    cache.sync_messages(tmp_path)
    assert not cache.incomplete and len(cache.offsets) == cache.collected_count == 5000
    assert cache.messages_offset == path.stat().st_size
    assert len(cache.member_user_keys) == len(cache.seen_ids) == 5000


@pytest.mark.parametrize("timeout,restored,last_live,first,response,confirmed", [
    (38*60 + 59, 39*60 + 58, 48*60 + 23.100, 48*60 + 53.153, 49*60 + 11, 49*60 + 19.276),
    (81*60 + 15.139, 82*60 + 15.369, 83*60 + 26.800, 83*60 + 56.809, None, 84*60 + 17.221),
])
def test_recorded_end_windows_and_unknown_second_response(timeout, restored, last_live, first, response, confirmed):
    """两份候选 50 现场记录的北京时间折算为过零点秒数。第二场响应时间未知，分列边界。"""
    health = rank_health.RankHealth()
    health.failure("thousand", "thousand_timeout", "10s", timeout)
    assert health.error()[0] == "thousand_timeout" and timeout < restored < last_live
    health.success("thousand")
    assert health.error() == (None, None) and health.sources["thousand"]["failures"] == 1
    obs = dict(seq=10, last_live=last_live, first_end=first, confirmed=None,
               natural=False, broken=9, ended_interval=10)
    # 第二场 01:24:13.457 尚未在摘要中看到新码，精确响应不明。只验证候选时点。
    cases = [(response, True)] if response else [
        (last_live, False), (first - .001, True), (84*60 + 13.458, True), (confirmed, True)]
    for at, expected in cases:
        trial = rank_health.RankHealth(health.sources)
        trial.defer("thousand", at, obs, 30)
        if expected:
            assert not trial.reconcile(obs, at, 30)
        end = obs | dict(seq=11, natural=True, confirmed=confirmed)
        assert trial.reconcile(end, confirmed, 30, closing=True)
        assert (trial.error()[0] is None) == expected
        for broken in [dict(broken=11), dict(last_live=confirmed), dict(natural=False)]:
            trial = rank_health.RankHealth(health.sources)
            trial.defer("thousand", at, obs, 30)
            assert trial.reconcile(end | broken, confirmed, 30, closing=True)
            assert trial.error()[0] == "thousand_parse_failed"


def test_pending_never_hides_earlier_fault_and_elapsed_cutoff():
    state = rank_health.RankHealth()
    state.failure("thousand", "thousand_timeout", "超时", 50)
    obs = dict(seq=1, natural=False, first_end=None, confirmed=None, broken=1, last_live=60, ended_interval=10)
    state.defer("thousand", 80, obs, 30)
    assert not state.reconcile(obs, 149.99, 30)
    assert state.error()[0] == "thousand_timeout"
    assert state.reconcile(obs, 150, 30)
    assert state.error()[0] == "thousand_parse_failed"
    assert state.sources["thousand"]["failures"] == 2


def test_late_profile_updates_order_each_field_independently(tmp_path):
    with closing(connect(book_path(tmp_path, TOKEN))) as db:
        for at, fields in [
            (10, dict(nickname="初名")),
            (30, dict(pay_grade_level=20)),
            (20, dict(nickname="新名", hidden=True)),
            (40, dict(mystery_man=2)),
            (35, dict(nickname="🗽***", hidden=False, mystery_man=1)),
            (15, dict(nickname="旧名", fans_club_level=12)),
        ]:
            observe(db, dict(uid="42", **fields), at, "999")
        person = profile_for(db, {"uid": "42"})
        assert person["display_name"] == "🗽***" and person["nickname"] == "新名"
        assert person["hidden"] is False and person["mystery_man"] == 2
        assert (person["fans_club_level"], person["pay_grade_level"]) == (12, 20)


def test_zero_uid_uses_valid_id_str_before_setting_placeholder():
    wire = field(1, 0) + field(1028, "987654321") + field(3, "dou1229")
    user = milestone(user=wire)["sender"]
    assert user["uid"] == "987654321" and not user.get("id_placeholder")
    assert valid_name(user) == "dou1229"
    assert parser._extract_user(None, wire + field(46, "111111"))["id_placeholder"]
    assert parser._extract_user(None, field(1, 111111) + field(1028, "0"))["id_placeholder"]
    assert parser._extract_user(None, field(1, 123) + field(1028, "456"))["uid"] == "123"
    obj = SimpleNamespace(id_str="789", id="101")
    assert parser._extract_user(obj, field(1, 0) + field(1028, "-1"))["uid"] == "789"
    assert not parser._extract_user(None, field(3, "游客")).get("id_placeholder")


def test_active_room_trims_idle_views_before_refusing_growth(rank_room, tmp_path):
    writer, get = rank_room()
    writer.append_messages([_msg("member", 1001, uid="101")])
    _rank_snapshot(writer, [_rank_row("w1", 1, 1, uid="101")], 1, "thousand")
    _rank_snapshot(writer, [_rank_row("w1", 1, 2, uid="101"), _rank_row("w2", 2, 1, uid="102")], 2, "thousand")
    persist(writer, tmp_path)
    get("summary")
    get("messages")
    get("visitors")
    get("ranks/thousand", change_seq=1)
    reader = get.reader
    idle, = reader._cache.values()
    rank = idle.ranks["thousand"]
    assert idle.page and idle.cached_trend and idle.visitor_page and idle.profiles and idle.enriched
    assert rank.selected and rank.view_bytes["selected"]
    last, cursor, before = rank.last, idle.messages_offset, idle.reserved
    _, read_other = rank_room("7200")
    read_other("summary")
    idle, owner = reader._cache.values()
    idle.live = owner.live = True
    reader.budget = idle.reserved + owner.reserved
    needed = owner.reserved + idle.page_bytes
    idle.busy = 1
    assert not reader._reserve(owner, needed) and idle.page
    idle.busy = 0
    assert reader._reserve(owner, needed)
    assert idle.reserved == idle.size() < before and idle.reserved + owner.reserved <= reader.budget
    assert idle.page is idle.visitor_page is rank.selected is None
    assert not (idle.profiles or idle.cached_trend or idle.enriched or rank.view_bytes.get("selected"))
    assert idle.messages_offset == cursor and idle.seen_ids and idle.trend[60]
    assert rank.last is last and rank.identities and len(reader._cache) == 2


def test_http_catchup_releases_milestone_projection_without_profile_refresh(rank_room, tmp_path):
    writer, get = rank_room()
    writer.append_messages([_event("101", "w1", 1001)])
    persist(writer, tmp_path)
    assert len(get("ranks/thousand")["supplements"]) == 1
    entry, = get.reader._cache.values()
    version = entry.profile_version
    assert entry.enriched["milestones"][2] > 0
    _rank_snapshot(writer, [_rank_row("w1", 1, 1500, uid="101")], 2, "thousand")
    assert get("ranks/thousand")["supplements"] == []
    assert entry.profile_version == version and "milestones" not in entry.enriched
    assert entry.reserved == entry.size()
