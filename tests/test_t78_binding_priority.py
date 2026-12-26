"""T78 高阶回归：Schema v10、总开关与三通道、固定实例绑定、优先级与已登录偏好、抢占与交付。"""
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
import sqlite3

import pytest

from console_helpers import ImmediateQueries, observe_room
from src.companion.manager import CompanionManager
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.instance_pool import InstancePool
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.storage import SCHEMA_VERSION, Store
from src.origin_stream import ledger as origin_ledger
from test_scheduler_integration import Child, Clock, Network, pump, wait_for_first_snapshot


@pytest.fixture(autouse=True)
def isolate_lock_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "instance-locks"))


def ticks(env, count=4):
    for _ in range(count):
        env.scheduler.tick()


def make_env(tmp_path, vms=None, preset=None):
    clock, network = Clock(), Network()
    store = Store(tmp_path / "state" / "orchestrator.sqlite3")
    vm_state = dict(vms or {0: True, 1: True, 2: True})
    boot_calls = []

    def launch_player(vmindex, stop_event=None):
        boot_calls.append(vmindex)
        vm_state[vmindex] = True
        return True

    mumu = SimpleNamespace(
        list_available_instances=lambda: [
            dict(vmindex=i, name=f"模拟器-{i}", android_started=started)
            for i, started in sorted(vm_state.items())
        ],
        launch_player=launch_player,
    )
    pool = InstancePool(mumu)
    env = SimpleNamespace(
        clock=clock,
        network=network,
        store=store,
        children=[],
        tmp=tmp_path,
        pool=pool,
        vms=vm_state,
        boot_calls=boot_calls,
        child_options={},
    )

    def factory(**kw):
        child = Child(**kw, **env.child_options)
        env.children.append(child)
        return child

    env.factory = factory
    recordings = tmp_path / "recordings"
    recordings.mkdir(parents=True, exist_ok=True)
    env.scheduler = Scheduler(
        store,
        recordings,
        list(preset) if preset is not None else sorted(vm_state),
        pool=pool,
        query_executor=ImmediateQueries(network),
        handle_factory=factory,
        clock=clock,
        ended_interval_sec=1,
        auto_scan=False,
        process_probe=lambda job: "absent",
    )
    wait_for_first_snapshot(env.scheduler)
    return env


def run_cmd(env, kind, subject, payload=None):
    key = env.store.enqueue_command(kind, subject, payload=payload or {}, now=env.clock())
    ticks(env, 4)
    return env.store.row("SELECT * FROM commands WHERE id=?", (key,))


def live_room(raw, room_id, uid, nickname=None):
    return ResolvedRoom(
        raw,
        RoomStatus.LIVE,
        room_id=str(room_id),
        anchor_uid=str(uid),
        nickname=nickname or f"主播{raw}",
        stream_candidates=[
            dict(tier=5, protocol="flv", url=f"https://cdn.invalid/{room_id}.flv", level=5, bitrate=5000, resolution="1080p")
        ],
    )


def test_schema_v11_and_rejects_v10(tmp_path):
    assert SCHEMA_VERSION == 13
    old_path = tmp_path / "old.sqlite3"
    with sqlite3.connect(old_path) as raw:
        raw.executescript("CREATE TABLE legacy(id INT); PRAGMA user_version=12;")
    with pytest.raises(ValueError, match="拒绝覆盖或自动迁移"):
        Store(old_path)

    with closing(Store(tmp_path / "fresh.sqlite3")) as store:
        assert store.row("PRAGMA user_version")["user_version"] == 13
        tid = store.add_target("alpha")
        row = store.row("SELECT auto_record,simulator_enabled,priority,bound_vmindex FROM targets WHERE id=?", (tid,))
        assert row == dict(auto_record=1, simulator_enabled=1, priority=2, bound_vmindex=None)


def test_master_switch_and_three_orthogonal_channels(tmp_path):
    env = make_env(tmp_path, vms={0: False})
    try:
        runtime = SimpleNamespace(
            store=env.store,
            config=SimpleNamespace(data_dir=tmp_path / "state", output_dir=tmp_path / "recordings", scan_interval=30.0),
        )
        companion = CompanionManager(runtime)

        # 纯原始流主播：自动录制=开，模拟器=关，原始流=开，伴随=关
        t_origin = env.store.add_target("only_origin", auto_record=True)
        cmd = run_cmd(env, "update", t_origin, {"simulator_enabled": False})
        assert cmd["status"] == "succeeded"
        origin_ledger.configure(env.store, t_origin, enabled=True, min_tier=4, max_tier=5, now=env.clock())

        room = live_room("only_origin", "7001", "8001")
        env.network.rooms["only_origin"] = room
        observe_room(env.store, t_origin, room, env.clock())
        ticks(env, 4)

        # 不建模拟器任务、不触发模拟器开机、不启伴随采集；但原始流已开且建立了本场意图
        assert env.store.rows("SELECT * FROM jobs WHERE target_id=?", (t_origin,)) == []
        assert env.boot_calls == []
        assert companion._discover_active_targets() == {}
        o_row = env.store.row("SELECT state FROM origin_stream_sessions WHERE target_id=?", (t_origin,))
        assert o_row and o_row["state"] == "recording"
        t_row = env.store.row("SELECT session_key,record_session_key FROM targets WHERE id=?", (t_origin,))
        assert t_row["record_session_key"] == t_row["session_key"]

        # 录中关「自动录制」总开关：不打断已开始的纯原始流本场
        assert run_cmd(env, "update", t_origin, {"auto_record": False})["status"] == "succeeded"
        ticks(env, 2)
        assert env.store.row("SELECT state FROM origin_stream_sessions WHERE target_id=?", (t_origin,))["state"] == "recording"

        # 「停止本场」统停本场全部通道（含原始流）并建立本场抑制
        stop_cmd = run_cmd(env, "stop_target", t_origin, {"session_key": t_row["session_key"]})
        assert stop_cmd["status"] == "succeeded"
        o_after = env.store.row("SELECT state,last_error_code FROM origin_stream_sessions WHERE target_id=?", (t_origin,))
        assert o_after["state"] == "finalizing" and o_after["last_error_code"] == "stopped_by_user"
        assert env.store.row("SELECT suppressed_session FROM targets WHERE id=?", (t_origin,))["suppressed_session"] == t_row["session_key"]

        # 自动录制=关、只开原始流：开播不自动录；点「立即开录」只开原始流，不建模拟器任务
        t_manual = env.store.add_target("manual_origin", auto_record=False)
        assert run_cmd(env, "update", t_manual, {"simulator_enabled": False})["status"] == "succeeded"
        origin_ledger.configure(env.store, t_manual, enabled=True, min_tier=5, max_tier=5, now=env.clock())
        room2 = live_room("manual_origin", "7002", "8002")
        env.network.rooms["manual_origin"] = room2
        observe_room(env.store, t_manual, room2, env.clock())
        ticks(env, 3)
        assert env.store.row("SELECT * FROM origin_stream_sessions WHERE target_id=?", (t_manual,)) is None
        assert env.store.rows("SELECT * FROM jobs WHERE target_id=?", (t_manual,)) == []

        rec_cmd = run_cmd(env, "record", t_manual)
        assert rec_cmd["status"] == "succeeded"
        assert env.store.row("SELECT state FROM origin_stream_sessions WHERE target_id=?", (t_manual,))["state"] == "recording"
        assert env.store.rows("SELECT * FROM jobs WHERE target_id=?", (t_manual,)) == []

        # 三通道全关点「立即开录」：拦截并报 no_capture_channel_enabled
        t_none = env.store.add_target("no_channel", auto_record=False)
        assert run_cmd(env, "update", t_none, {"simulator_enabled": False})["status"] == "succeeded"
        env.network.rooms["no_channel"] = live_room("no_channel", "7003", "8003")
        with pytest.raises(Exception) as exc_info:
            env.store.enqueue_command("record", t_none, now=env.clock())
        assert getattr(exc_info.value, "code", None) == "no_capture_channel_enabled"
    finally:
        env.scheduler.close()
        env.store.close()


def test_disable_simulator_mid_session_stops_only_simulator(tmp_path):
    env = make_env(tmp_path, vms={0: True})
    try:
        runtime = SimpleNamespace(
            store=env.store,
            config=SimpleNamespace(data_dir=tmp_path / "state", output_dir=tmp_path / "recordings", scan_interval=30.0),
        )
        companion = CompanionManager(runtime)
        tid = env.store.add_target("mixed", auto_record=True)
        assert run_cmd(env, "update", tid, {"companion_enabled": True})["status"] == "succeeded"
        origin_ledger.configure(env.store, tid, enabled=True, min_tier=5, max_tier=5, now=env.clock())
        room = live_room("mixed", "7101", "8101")
        env.network.rooms["mixed"] = room
        observe_room(env.store, tid, room, env.clock())
        pump(env, lambda: (env.store.active_job(tid) or {}).get("status") == "running")

        job = env.store.active_job(tid)
        assert job and job["status"] == "running"
        assert env.store.row("SELECT state FROM origin_stream_sessions WHERE target_id=?", (tid,))["state"] == "recording"
        assert len(companion._discover_active_targets()) == 1

        # 录中关闭「模拟器录制」：立刻平滑停模拟器，不停原始流和伴随，不设本场抑制
        assert run_cmd(env, "update", tid, {"simulator_enabled": False})["status"] == "succeeded"
        pump(env, lambda: env.store.active_job(tid) is None)
        ended_job = env.store.row("SELECT status,stop_reason FROM jobs WHERE id=?", (job["id"],))
        assert ended_job["status"] == "finished" and ended_job["stop_reason"] == "simulator_disabled"
        assert env.store.row("SELECT suppressed_session FROM targets WHERE id=?", (tid,))["suppressed_session"] is None
        assert env.store.row("SELECT state FROM origin_stream_sessions WHERE target_id=?", (tid,))["state"] == "recording"
        assert len(companion._discover_active_targets()) == 1

        # 重新打开「模拟器录制」：同场仍在播自动恢复模拟器录制
        assert run_cmd(env, "update", tid, {"simulator_enabled": True})["status"] == "succeeded"
        pump(env, lambda: (env.store.active_job(tid) or {}).get("status") == "running")
        resumed = env.store.active_job(tid)
        assert resumed and resumed["id"] != job["id"] and resumed["status"] == "running"
    finally:
        env.scheduler.close()
        env.store.close()


def test_fixed_binding_borrow_preempt_multi_owner_and_decoupled_enable(tmp_path):
    env = make_env(tmp_path, vms={1: True, 2: True, 3: True}, preset=[1, 2])
    try:
        # 1) 借用与主人抢回 + 主人优先于高优借用者（无死循环）
        t_owner_low = env.store.add_target("owner_low", auto_record=True)
        assert run_cmd(env, "update", t_owner_low, {"priority": 2, "bound_vmindex": 2})["status"] == "succeeded"

        t_guest_top = env.store.add_target("guest_top", auto_record=True)
        assert run_cmd(env, "update", t_guest_top, {"priority": 0})["status"] == "succeeded"

        t_filler = env.store.add_target("filler", auto_record=True)
        assert run_cmd(env, "update", t_filler, {"priority": 0})["status"] == "succeeded"

        # 占满 #1，让高优先级借用者 guest_top 借用 #2
        for tid, raw, rid, uid in ((t_filler, "filler", "7201", "8201"), (t_guest_top, "guest_top", "7202", "8202")):
            rm = live_room(raw, rid, uid)
            env.network.rooms[raw] = rm
            observe_room(env.store, tid, rm, env.clock())
            pump(env, lambda tid=tid: (env.store.active_job(tid) or {}).get("status") == "running")
        assert env.store.active_job(t_filler)["vmindex"] == 1
        assert env.store.active_job(t_guest_top)["vmindex"] == 2

        # 低优先级绑定主人 owner_low 开播：立刻平滑抢回 #2，高优先级 guest_top 回到排队且绝不反抢主人
        rm_owner = live_room("owner_low", "7203", "8203")
        env.network.rooms["owner_low"] = rm_owner
        observe_room(env.store, t_owner_low, rm_owner, env.clock())
        pump(env, lambda: (env.store.active_job(t_owner_low) or {}).get("status") == "running")
        assert env.store.active_job(t_owner_low)["vmindex"] == 2
        prev_guest = env.store.row(
            "SELECT status,stop_reason FROM jobs WHERE target_id=? AND status='finished' ORDER BY created_at DESC LIMIT 1",
            (t_guest_top,),
        )
        assert prev_guest and prev_guest["stop_reason"] == "preempted"
        assert env.store.row("SELECT suppressed_session,attempts FROM targets WHERE id=?", (t_guest_top,)) == {
            "suppressed_session": None,
            "attempts": 0,
        }
        # 连续多轮推进，确认高优先级 guest_top 不会反抢 #2 上的低优先级主人，稳定保持 pending
        ticks(env, 8)
        assert env.store.active_job(t_owner_low)["vmindex"] == 2
        assert env.store.active_job(t_guest_top)["status"] == "pending"

        # 2) 多主播绑同一台：高优先级绑定主人 owner_top 绑 #2 开播，顶掉同机低优先级主人 owner_low；owner_low 绝不换去其他机
        t_owner_top = env.store.add_target("owner_top", auto_record=True)
        assert run_cmd(env, "update", t_owner_top, {"priority": 0, "bound_vmindex": 2})["status"] == "succeeded"
        rm_otop = live_room("owner_top", "7204", "8204")
        env.network.rooms["owner_top"] = rm_otop
        observe_room(env.store, t_owner_top, rm_otop, env.clock())
        pump(env, lambda: (env.store.active_job(t_owner_top) or {}).get("status") == "running")
        assert env.store.active_job(t_owner_top)["vmindex"] == 2
        assert env.store.active_job(t_owner_low)["status"] == "pending"

        # 3) 与实例启用解耦：绑到未启用 #3 和未发现 #9，不开机不换机并给明确提示；启用 #3 后自动开录
        t_dis = env.store.add_target("bound_disabled", auto_record=True)
        assert run_cmd(env, "update", t_dis, {"bound_vmindex": 3})["status"] == "succeeded"
        rm_dis = live_room("bound_disabled", "7205", "8205")
        env.network.rooms["bound_disabled"] = rm_dis
        observe_room(env.store, t_dis, rm_dis, env.clock())

        t_miss = env.store.add_target("bound_missing", auto_record=True)
        assert run_cmd(env, "update", t_miss, {"bound_vmindex": 9})["status"] == "succeeded"
        rm_miss = live_room("bound_missing", "7206", "8206")
        env.network.rooms["bound_missing"] = rm_miss
        observe_room(env.store, t_miss, rm_miss, env.clock())
        ticks(env, 6)

        assert env.boot_calls == []
        assert env.store.active_job(t_dis)["status"] == "pending"
        assert env.store.active_job(t_dis)["error_reason"] == "bound_instance_disabled"
        assert env.store.active_job(t_miss)["status"] == "pending"
        assert env.store.active_job(t_miss)["error_reason"] == "bound_instance_not_found"

        # 在实例页启用 #3 后，即使高优先级 guest_top 在排队，绑定主人 t_dis 也能拿到 #3（且随后停用空闲绑定实例允许无需先解绑）
        assert run_cmd(env, "instance", "3", {"enabled": True})["status"] == "succeeded"
        pump(env, lambda: (env.store.active_job(t_dis) or {}).get("status") == "running")
        assert env.store.active_job(t_dis)["vmindex"] == 3
    finally:
        env.scheduler.close()
        env.store.close()


def test_no_head_of_line_blocking_targeted_boot_and_rebind_switch(tmp_path):
    env = make_env(tmp_path, vms={1: True, 2: False}, preset=[1, 2])
    try:
        t_bound = env.store.add_target("bound_offline", auto_record=True)
        assert run_cmd(env, "update", t_bound, {"bound_vmindex": 2})["status"] == "succeeded"
        t_auto = env.store.add_target("auto_live", auto_record=True)

        # 绑定离线机 #2 的主播先开播，自动分配主播后开播：不阻塞自动分配拿 #1，且定向开机 #2
        rm_b = live_room("bound_offline", "7301", "8301")
        rm_a = live_room("auto_live", "7302", "8302")
        env.network.rooms["bound_offline"] = rm_b
        env.network.rooms["auto_live"] = rm_a
        observe_room(env.store, t_bound, rm_b, env.clock())
        env.clock.advance(1)
        observe_room(env.store, t_auto, rm_a, env.clock())

        pump(env, lambda: (env.store.active_job(t_auto) or {}).get("status") == "running")
        assert env.store.active_job(t_auto)["vmindex"] == 1
        pump(env, lambda: (env.store.active_job(t_bound) or {}).get("status") == "running")
        assert env.store.active_job(t_bound)["vmindex"] == 2
        assert env.boot_calls == [2]

        # 停掉 #2 上的 t_bound 让 #2 空闲，测试录中改绑定 interrupt_current=False vs True
        assert run_cmd(env, "stop_target", t_bound, {"session_key": env.store.row("SELECT session_key FROM targets WHERE id=?", (t_bound,))["session_key"]})["status"] == "succeeded"
        pump(env, lambda: env.store.active_job(t_bound) is None)

        old_job_id = env.store.active_job(t_auto)["id"]
        # 不打断当前轮次：继续留在 #1
        assert run_cmd(env, "update", t_auto, {"bound_vmindex": 2, "interrupt_current": False})["status"] == "succeeded"
        ticks(env, 4)
        assert env.store.active_job(t_auto)["id"] == old_job_id and env.store.active_job(t_auto)["vmindex"] == 1

        # 立即平滑切换：平滑停止旧任务（rebind_switch）并自动切到 #2 续录
        assert run_cmd(env, "update", t_auto, {"bound_vmindex": 2, "interrupt_current": True})["status"] == "succeeded"
        pump(env, lambda: (env.store.active_job(t_auto) or {}).get("vmindex") == 2 and env.store.active_job(t_auto)["status"] == "running")
        old_row = env.store.row("SELECT status,stop_reason FROM jobs WHERE id=?", (old_job_id,))
        assert old_row["status"] == "finished" and old_row["stop_reason"] == "rebind_switch"
    finally:
        env.scheduler.close()
        env.store.close()


def test_priority_logged_in_preference_swap_and_account_expired(tmp_path):
    env = make_env(tmp_path, vms={0: True, 1: True}, preset=[0, 1])
    try:
        # 标记 #0 为已登录抖音，#1 保持未登录
        assert run_cmd(env, "instance", "0", {"douyin_logged_in": True})["status"] == "succeeded"
        assert env.store.row("SELECT douyin_logged_in FROM instances WHERE vmindex=0")["douyin_logged_in"] == 1

        # 低优先级 C 开播：优先避让已登录 #0，选择未登录 #1
        t_c = env.store.add_target("low_c", auto_record=True)
        rm_c = live_room("low_c", "7401", "8401")
        env.network.rooms["low_c"] = rm_c
        observe_room(env.store, t_c, rm_c, env.clock())
        pump(env, lambda: (env.store.active_job(t_c) or {}).get("status") == "running")
        assert env.store.active_job(t_c)["vmindex"] == 1

        # 低优先级 D 开播：无未登录空机，临时借用已登录 #0
        t_d = env.store.add_target("low_d", auto_record=True)
        rm_d = live_room("low_d", "7402", "8402")
        env.network.rooms["low_d"] = rm_d
        observe_room(env.store, t_d, rm_d, env.clock())
        pump(env, lambda: (env.store.active_job(t_d) or {}).get("status") == "running")
        assert env.store.active_job(t_d)["vmindex"] == 0

        # 让 C 停止释放 #1（现在 #0 已登录在录低优先级 D，#1 未登录空闲）
        assert run_cmd(env, "stop_target", t_c, {"session_key": env.store.row("SELECT session_key FROM targets WHERE id=?", (t_c,))["session_key"]})["status"] == "succeeded"
        pump(env, lambda: env.store.active_job(t_c) is None)

        # 高优先级 A 开播：即使 #1 空闲，也平滑换出已登录 #0 上的低优先级 D，A 占 #0，D 自动换去 #1 续录
        t_a = env.store.add_target("top_a", auto_record=True)
        assert run_cmd(env, "update", t_a, {"priority": 0})["status"] == "succeeded"
        rm_a = live_room("top_a", "7403", "8403")
        env.network.rooms["top_a"] = rm_a
        observe_room(env.store, t_a, rm_a, env.clock())
        pump(env, lambda: (env.store.active_job(t_a) or {}).get("status") == "running" and (env.store.active_job(t_d) or {}).get("status") == "running")
        assert env.store.active_job(t_a)["vmindex"] == 0
        assert env.store.active_job(t_d)["vmindex"] == 1

        # 正在 #0 录制的 Worker 触发普通 login_blocked：绝不清除已登录标记
        child_a = next(c for c in reversed(env.children) if c.spec.vmindex == 0 and c.is_alive())
        child_a.emit("login_blocked", reason="login_blocked")
        ticks(env, 3)
        assert env.store.row("SELECT douyin_logged_in,login_expired_at FROM instances WHERE vmindex=0") == {
            "douyin_logged_in": 1,
            "login_expired_at": None,
        }

        # 触发明确 account_expired：自动清除 #0 的已登录标记并记告警时间与原因
        child_a.emit("account_expired", reason="emulator_account_expired")
        ticks(env, 3)
        inst0 = env.store.row("SELECT douyin_logged_in,login_expired_at,login_expired_reason FROM instances WHERE vmindex=0")
        assert inst0["douyin_logged_in"] == 0
        assert inst0["login_expired_at"] is not None
        assert inst0["login_expired_reason"] == "emulator_account_expired"

        # 忙碌时也允许单独把 douyin_logged_in 重新勾回，并自动清空过期告警
        assert run_cmd(env, "instance", "0", {"douyin_logged_in": True})["status"] == "succeeded"
        inst0_after = env.store.row("SELECT douyin_logged_in,login_expired_at,login_expired_reason FROM instances WHERE vmindex=0")
        assert inst0_after == {"douyin_logged_in": 1, "login_expired_at": None, "login_expired_reason": None}
    finally:
        env.scheduler.close()
        env.store.close()


def test_full_busy_victim_selection_and_boot_before_preempt(tmp_path):
    # 1) 有未开机已启用实例时：高优先级开播先拉起离线机，不打断正在录的低优先级
    env = make_env(tmp_path, vms={0: True, 1: False}, preset=[0, 1])
    try:
        t_low = env.store.add_target("low_first", auto_record=True)
        rm_low = live_room("low_first", "7501", "8501")
        env.network.rooms["low_first"] = rm_low
        observe_room(env.store, t_low, rm_low, env.clock())
        pump(env, lambda: (env.store.active_job(t_low) or {}).get("status") == "running")
        low_job_id = env.store.active_job(t_low)["id"]

        t_top = env.store.add_target("top_boot", auto_record=True)
        assert run_cmd(env, "update", t_top, {"priority": 0})["status"] == "succeeded"
        rm_top = live_room("top_boot", "7502", "8502")
        env.network.rooms["top_boot"] = rm_top
        observe_room(env.store, t_top, rm_top, env.clock())
        pump(env, lambda: (env.store.active_job(t_top) or {}).get("status") == "running")

        # 低优先级全程未被抢占，高优先级通过拉起 #1 拿到机器
        assert env.boot_calls == [1]
        assert env.store.active_job(t_low)["id"] == low_job_id
        assert env.store.active_job(t_top)["vmindex"] == 1
    finally:
        env.scheduler.close()
        env.store.close()

    # 2) 全忙无空机无离线机时挑人：优先挑借用别家绑定机的，其次挑最晚开录的；同级不互抢
    env2 = make_env(tmp_path / "busy", vms={1: True, 2: True}, preset=[1, 2])
    try:
        # 让一个未开播主播绑定 #2（标记 #2 为有主人的实例）
        t_sleeping = env2.store.add_target("sleeping_owner", auto_record=True)
        assert run_cmd(env2, "update", t_sleeping, {"bound_vmindex": 2})["status"] == "succeeded"

        t_early = env2.store.add_target("low_early", auto_record=True)
        t_late_borrow = env2.store.add_target("low_borrow", auto_record=True)
        for tid, raw, rid, uid in ((t_early, "low_early", "7601", "8601"), (t_late_borrow, "low_borrow", "7602", "8602")):
            env2.clock.advance(5)
            rm = live_room(raw, rid, uid)
            env2.network.rooms[raw] = rm
            observe_room(env2.store, tid, rm, env2.clock())
            pump(env2, lambda tid=tid: (env2.store.active_job(tid) or {}).get("status") == "running")
        # early 拿到公共机 #1，late_borrow 借用 #2
        assert env2.store.active_job(t_early)["vmindex"] == 1
        assert env2.store.active_job(t_late_borrow)["vmindex"] == 2

        # 中优先级主播开播：优先抢 #2 上临时借用别家绑定机的 low_borrow，保留公共机上较早开录的 low_early
        t_p1 = env2.store.add_target("p1_new", auto_record=True)
        assert run_cmd(env2, "update", t_p1, {"priority": 1})["status"] == "succeeded"
        rm_p1 = live_room("p1_new", "7603", "8603")
        env2.network.rooms["p1_new"] = rm_p1
        observe_room(env2.store, t_p1, rm_p1, env2.clock())
        pump(env2, lambda: (env2.store.active_job(t_p1) or {}).get("status") == "running")
        assert env2.store.active_job(t_p1)["vmindex"] == 2
        assert env2.store.active_job(t_early)["vmindex"] == 1

        # 同级中优先级再开播：只抢更低优先级 #1 上的低优先级 low_early，绝不抢 #2 上同级的中优先级 p1_new
        t_p1_b = env2.store.add_target("p1_second", auto_record=True)
        assert run_cmd(env2, "update", t_p1_b, {"priority": 1})["status"] == "succeeded"
        rm_p1b = live_room("p1_second", "7604", "8604")
        env2.network.rooms["p1_second"] = rm_p1b
        observe_room(env2.store, t_p1_b, rm_p1b, env2.clock())
        pump(env2, lambda: (env2.store.active_job(t_p1_b) or {}).get("status") == "running")
        assert env2.store.active_job(t_p1_b)["vmindex"] == 1
        assert env2.store.active_job(t_p1)["vmindex"] == 2

        # 第三个中优先级开播：同级绝不互抢，稳稳排队
        t_p1_c = env2.store.add_target("p1_third", auto_record=True)
        assert run_cmd(env2, "update", t_p1_c, {"priority": 1})["status"] == "succeeded"
        rm_p1c = live_room("p1_third", "7605", "8605")
        env2.network.rooms["p1_third"] = rm_p1c
        observe_room(env2.store, t_p1_c, rm_p1c, env2.clock())
        ticks(env2, 6)
        assert env2.store.active_job(t_p1_c)["status"] == "pending"
        assert env2.store.active_job(t_p1)["status"] == "running"
        assert env2.store.active_job(t_p1_b)["status"] == "running"
    finally:
        env2.scheduler.close()
        env2.store.close()


def test_http_api_targets_instances_and_lan_origin_settings(tmp_path):
    from fastapi.testclient import TestClient
    from src.orchestrator.server import ServerConfig, create_app
    from console_helpers import TestRuntime
    import uuid

    env = make_env(tmp_path, vms={0: True, 2: True}, preset=[0, 2])
    try:
        rt = TestRuntime(env.store)
        rt.config = ServerConfig(tmp_path / "state", tmp_path / "recordings", [0, 2])
        app = create_app(rt.config, rt)
        client = TestClient(app)

        tid = env.store.add_target("api_demo", auto_record=True)

        # 1) PATCH /api/targets 支持 simulator_enabled / priority / bound_vmindex(含 null 解绑) / interrupt_current
        r1 = client.patch(
            f"/api/targets/{tid}",
            json={"simulator_enabled": False, "priority": 0, "bound_vmindex": 2},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert r1.status_code in (200, 202), r1.text
        ticks(env, 3)

        listed = client.get("/api/targets").json()["items"]
        item = next(x for x in listed if x["id"] == tid)
        assert item["simulator_enabled"] is False
        assert item["priority"] == 0
        assert item["bound_vmindex"] == 2
        assert item["bound_instance_name"] == "模拟器-2"
        assert item["bound_instance_status"] == "idle"

        # 拒绝 bool 混入 priority
        bad = client.patch(
            f"/api/targets/{tid}",
            json={"priority": True},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert bad.status_code == 422

        # 显式传 null 解绑回自动分配
        r_unbind = client.patch(
            f"/api/targets/{tid}",
            json={"bound_vmindex": None},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert r_unbind.status_code in (200, 202), r_unbind.text
        ticks(env, 3)
        item2 = next(x for x in client.get("/api/targets").json()["items"] if x["id"] == tid)
        assert item2["bound_vmindex"] is None and item2["bound_instance_status"] is None

        # 2) PATCH /api/instances 支持独立更新 douyin_logged_in
        r_inst = client.patch(
            "/api/instances/0",
            json={"douyin_logged_in": True},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert r_inst.status_code in (200, 202), r_inst.text
        ticks(env, 3)
        inst0 = next(x for x in client.get("/api/instances").json()["items"] if x["vmindex"] == 0)
        assert inst0["douyin_logged_in"] is True and inst0["login_expired_at"] is None

        # 3) 局域网非 127.0.0.1 请求可以读写原始流设置，但 /api/local/companion 依然严格拒绝 403
        lan_headers = {"host": "192.168.1.50:8000", "origin": "http://192.168.1.50:8000"}
        lan_origin = client.post(
            f"/api/origin-stream/settings/{tid}",
            json={"enabled": True, "min_tier": 4, "max_tier": 5},
            headers=lan_headers,
        )
        assert lan_origin.status_code == 200, lan_origin.text
        assert lan_origin.json() == {"enabled": True, "min_tier": 4, "max_tier": 5}
        assert client.get(f"/api/origin-stream/settings/{tid}", headers=lan_headers).status_code == 200

        lan_comp = client.get("/api/local/companion/settings", headers=lan_headers)
        assert lan_comp.status_code == 403
    finally:
        env.scheduler.close()
        env.store.close()


def test_review_edge_cases_not_discovered_cooldown_demand_and_pending_bound(tmp_path, monkeypatch):
    """覆盖双轴审查查出的 3 个调度边界：失联已启用绑定机、不误踢无关锁机、高优不夺取主人正排队的绑定机。"""
    from src.orchestrator import instance_priority
    from src.orchestrator.queries import Queries

    # 1) 已启用绑定机失联（not_discovered）与开机失败冷却期不误报 bound_instance_busy
    env = make_env(tmp_path / "case1", vms={0: True, 1: False}, preset=[0, 1])
    try:
        t_miss = env.store.add_target("miss_anchor", auto_record=True)
        t_cool = env.store.add_target("cool_anchor", auto_record=True)
        assert run_cmd(env, "update", t_miss, {"bound_vmindex": 0})["status"] == "succeeded"
        assert run_cmd(env, "update", t_cool, {"bound_vmindex": 1})["status"] == "succeeded"

        # 模拟 #0 失联但保留已启用记录（reason='not_discovered'），#1 处于 launch_failed 冷却期
        with env.store.transaction() as db:
            db.execute("UPDATE instances SET status='offline', reason='not_discovered' WHERE vmindex=0")
            db.execute(
                "UPDATE instances SET status='offline', reason='launch_failed', boot_attempts=1, boot_retry_at=? WHERE vmindex=1",
                (env.clock() + 300,),
            )

        rm_miss = live_room("miss_anchor", "7701", "8701")
        rm_cool = live_room("cool_anchor", "7702", "8702")
        env.network.rooms["miss_anchor"] = rm_miss
        env.network.rooms["cool_anchor"] = rm_cool
        observe_room(env.store, t_miss, rm_miss, env.clock())
        observe_room(env.store, t_cool, rm_cool, env.clock())
        ticks(env, 4)

        q = Queries(env.store)
        proj = {item["id"]: item for item in q.listing("targets", {})["items"]}
        assert proj[t_miss]["bound_instance_status"] == "not_discovered"
        assert env.store.active_job(t_miss)["error_reason"] == "bound_instance_not_found"
        # 冷却期内保持空错误码，绝不误报 bound_instance_busy
        assert env.store.active_job(t_cool)["error_reason"] is None
    finally:
        env.scheduler.close()
        env.store.close()

    # 2) 空闲槽位命中第一台即可用后立即停止，不对排在后面的受锁测试机写 instance_demand
    env2 = make_env(tmp_path / "case2", vms={0: True, 1: True}, preset=[0, 1])
    try:
        monkeypatch.setattr(instance_priority, "busy", lambda vm: vm == 1)
        t_ok = env2.store.add_target("free_first", auto_record=True)
        rm_ok = live_room("free_first", "7703", "8703")
        env2.network.rooms["free_first"] = rm_ok
        observe_room(env2.store, t_ok, rm_ok, env2.clock())
        pump(env2, lambda: (env2.store.active_job(t_ok) or {}).get("status") == "running")
        assert env2.store.active_job(t_ok)["vmindex"] == 0
        assert not env2.store.rows("SELECT * FROM instance_demand WHERE vmindex=1")
    finally:
        env2.scheduler.close()
        env2.store.close()

    # 3) 高优自动任务与低优绑定主人同轮排队，高优绝不抢占绑定主人正在等待的机位
    env3 = make_env(tmp_path / "case3", vms={0: True}, preset=[0])
    try:
        monkeypatch.setattr(instance_priority, "busy", lambda vm: False)
        t_borrower = env3.store.add_target("borrower_c", auto_record=True)
        t_owner = env3.store.add_target("owner_b", auto_record=True)
        t_top = env3.store.add_target("top_a", auto_record=True)
        assert run_cmd(env3, "update", t_owner, {"bound_vmindex": 0, "priority": 2})["status"] == "succeeded"
        assert run_cmd(env3, "update", t_top, {"priority": 0})["status"] == "succeeded"

        rm_c = live_room("borrower_c", "7704", "8704")
        env3.network.rooms["borrower_c"] = rm_c
        observe_room(env3.store, t_borrower, rm_c, env3.clock())
        pump(env3, lambda: (env3.store.active_job(t_borrower) or {}).get("status") == "running")
        assert env3.store.active_job(t_borrower)["vmindex"] == 0

        # 同轮让高优先级自动分配 A 和低优先级绑定主人 B 同时开播排队
        rm_a = live_room("top_a", "7705", "8705")
        rm_b = live_room("owner_b", "7706", "8706")
        env3.network.rooms["top_a"] = rm_a
        env3.network.rooms["owner_b"] = rm_b
        observe_room(env3.store, t_top, rm_a, env3.clock())
        observe_room(env3.store, t_owner, rm_b, env3.clock())
        pump(env3, lambda: (env3.store.active_job(t_owner) or {}).get("status") == "running")
        assert env3.store.active_job(t_owner)["vmindex"] == 0
        assert env3.store.active_job(t_top)["status"] == "pending"
    finally:
        env3.scheduler.close()
        env3.store.close()


def test_tier2_boots_offline_unlogged_before_using_idle_logged_and_falls_back_when_none_available(tmp_path):
    # 场景 1 & 2：#1 已登录开机空闲，#0 未登录关机（已启用）-> 低优先级 A 优先拉起 #0；#0 忙后低优先级 B 兜底借用 #1。
    env = make_env(tmp_path / "boot_unlogged", vms={0: False, 1: True}, preset=[0, 1])
    try:
        assert run_cmd(env, "instance", "1", {"douyin_logged_in": True})["status"] == "succeeded"

        t1 = env.store.add_target("low_1", auto_record=True)
        rm1 = live_room("low_1", "7801", "8801")
        env.network.rooms["low_1"] = rm1
        observe_room(env.store, t1, rm1, env.clock())
        pump(env, lambda: (env.store.active_job(t1) or {}).get("status") == "running")
        assert env.store.active_job(t1)["vmindex"] == 0
        assert env.boot_calls == [0]

        t2 = env.store.add_target("low_2", auto_record=True)
        rm2 = live_room("low_2", "7802", "8802")
        env.network.rooms["low_2"] = rm2
        observe_room(env.store, t2, rm2, env.clock())
        pump(env, lambda: (env.store.active_job(t2) or {}).get("status") == "running")
        assert env.store.active_job(t2)["vmindex"] == 1
    finally:
        env.scheduler.close()
        env.store.close()

    # 场景 3：未登录 #0 未启用时，低优先级不干等也不开机，直接兜底借用已登录空闲 #1。
    env2 = make_env(tmp_path / "disabled_unlogged", vms={0: False, 1: True}, preset=[1])
    try:
        assert run_cmd(env2, "instance", "1", {"douyin_logged_in": True})["status"] == "succeeded"
        t3 = env2.store.add_target("low_3", auto_record=True)
        rm3 = live_room("low_3", "7803", "8803")
        env2.network.rooms["low_3"] = rm3
        observe_room(env2.store, t3, rm3, env2.clock())
        pump(env2, lambda: (env2.store.active_job(t3) or {}).get("status") == "running")
        assert env2.store.active_job(t3)["vmindex"] == 1
        assert env2.boot_calls == []
    finally:
        env2.scheduler.close()
        env2.store.close()

