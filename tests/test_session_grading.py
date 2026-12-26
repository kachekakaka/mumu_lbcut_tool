"""同一份媒体从身份观察、归档到整场选择和派发。"""
import asyncio
from contextlib import closing
import json
from pathlib import Path
import shutil
from uuid import uuid4

import pytest
import yaml

from src.orchestrator import playback, recording_archive, segment_checks, session_ledger
from src.orchestrator.session_upload_api import selection, confirm_selection
from src.orchestrator.storage import Store
from src.orchestrator.upload_platform import BridgeError
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from console_helpers import observe_room
from test_media_queue import step, apply
from test_session_deliveries import (STARTED, BINDING, add_job, room, capture, emit, current,
                                     finish_worker, delivery)


def observe(store, job, action, seconds, probe, status="verified", *, accepted=True, generation=1):
    return emit(store,job,"room_identity_check",STARTED+seconds, action=action,accepted=accepted,
                generation_id=generation,identity_risk_number=1,probe_id=probe, prior_confirmed_at=STARTED,
                expected_room_id="1200",expected_anchor_uid="9001",sample_status=status,
                observed_room_id="1200",observed_anchor_uid="9900" if status=="mismatch" else "9001",
                sample_started_mono=100+seconds-.1,sample_finished_mono=100+seconds,
                sample_finished_at=STARTED+seconds,continuous=True)


def warn(store,job,index,kind="identity_unconfirmed"):
    emit(store,job,"segment_quality_warning",STARTED+2,segment_index=index,generation_id=1,
         flag=kind,identity_risk_number=1,offset_sec=0,position_kind="media")


def start(store,job,directory,media,index,identity="verified"):
    path = directory / f"part_{index:06d}.mp4"
    shutil.copyfile(media,path)
    fields = dict(generation_id=1,segment_index=index,file_path=str(path))
    emit(store,job,"segment_started",STARTED+2*index-1,**fields,
         playback_started_at=STARTED+2*index-1,room_identity_status=identity)
    return fields


def handoff(store,job,fields,opening="verified",ending="verified",reason="",tail=None):
    emit(store,job,"segment_handed_off",STARTED+fields["segment_index"]*2+1,**fields,closed=True,
         start_identity=dict(room_identity_status=opening),room_identity_status=ending,
         interruption_reason=reason,tail=tail,source_identity=recording_archive.identity(Path(fields["file_path"])))


def finish(store,target,job,reason="manual_stop"):
    with store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason=? WHERE id=?",(reason,job))
        session_ledger.close_session(db,target,current(store,target)["session_key"],reason,now=STARTED+100,merge_grace_sec=0)
        db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=?",(target,))
    finish_worker(store,job,STARTED+101)


def archive(store,job,index):
    for i in range(6):
        row = step(store,job,index,STARTED+200+i)
        if row["phase"] in ("staged","archived","held"):
            return step(store,job,index,STARTED+210)
    pytest.fail(str(row))


def consolidate(store, now=STARTED+215):
    from src.orchestrator import simulator_volumes
    mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: now)
    while mgr.step_once():
        pass


@pytest.mark.parametrize("delay,variant,allowed", [
    (4.277,"正常",True),(29.99,"正常",True),(30,"正常",True),(30.01,"正常",False),
    (4,"异主播",False),(4,"错房",False),(4,"废弃",True),(4,"跨代",False),
    (4,"缺一次",False),(4,"旧风险",False),(4,"重复样本",False)])
def test_identity_sequence(tmp_path,valid_media,delay,variant,allowed):
    with closing(Store(tmp_path/"db")) as store:
        target = store.add_target("live-a")
        job = add_job(store,target,room(),STARTED)
        f = start(store,job,capture(store,job,tmp_path/"录像"),valid_media,1)
        observe(store,job,"suspect",2,1,"unconfirmed")
        warn(store,job,1)
        if variant in ("异主播","错房","废弃"):
            observe(store,job,"suspect",2.3,2,"mismatch",accepted=variant!="废弃")
        if variant=="错房":
            warn(store,job,1,"identity_mismatch")
        observe(store,job,"suspect",2.5,3,"unconfirmed")
        observe(store,job,"sample",3,4)
        if variant!="缺一次":
            observe(store,job,"recovered",2+delay,4 if variant=="重复样本" else 5,generation=2 if variant=="跨代" else 1)
        handoff(store,job,f,ending="unconfirmed" if variant=="旧风险" else "verified")
        finish(store,target,job)
        with store.read_snapshot() as db:
            reason = segment_checks.proof_error(db,segment_checks.get(db,(job,1)))
            assert (not reason) == allowed,reason
            if variant=="异主播":
                assert reason=="曾读到其他主播"
            if variant=="错房":
                assert reason=="确认录错房"


@pytest.mark.parametrize("preparation", [(), ("sample",), ("recovered",), ("sample","recovered")])
def test_crossing_handoff_waits_only_for_identity_and_posts_once(delivery,valid_media,preparation):
    store,target,root,platform,services = delivery
    job = add_job(store,target,room(),STARTED)
    directory = capture(store,job,root)
    first = start(store,job,directory,valid_media,1)
    observe(store,job,"suspect",2,1,"unconfirmed")
    warn(store,job,1)
    handoff(store,job,first,ending="unconfirmed",reason="file_progress_stalled")
    assert step(store,job,1,STARTED+3)["phase"]=="validated"
    assert step(store,job,1,STARTED+4)["detail"]==segment_checks.AWAIT_IDENTITY
    second = start(store,job,directory,valid_media,2,"unconfirmed")
    warn(store,job,2)
    observe(store,job,"sample",4,2)
    observe(store,job,"recovered",6.277,3)
    handoff(store,job,second,opening="unconfirmed")
    handoff(store,job,start(store,job,directory,valid_media,3))
    if preparation:
        emit(store,job,"capture_session",STARTED+10,action="stopped",generation_id=1,capture_stopped_at=STARTED+10)
        for n,action in enumerate(preparation):
            emit(store,job,"room_identity_check",STARTED+11+n,action=action,accepted=True,continuous=False,
                 generation_id=1,identity_risk_number=1,probe_id=4+n,sample_started_at=STARTED+10.5+n,
                 reason="startup_identity_recheck" if action=="sample" else "",
                 expected_room_id="1200",expected_anchor_uid="9001",sample_status="verified")
    finish(store,target,job)
    for index in (1,2,3):
        result = archive(store,job,index)
        assert result["phase"]=="staged" and result["attempt"]==1,result
        if index==1:
            assert result["reason"]=="file_progress_stalled"
    consolidate(store)
    with store.read_snapshot() as db:
        segs = playback.room_segments(db,target,"1200","9001")
        assert len(segs)==1 and segs[0]["source_count"]==3 and segs[0]["contains_interrupted"] is True
    uploads,service = services()
    service.verify_media = lambda _: pytest.fail("已验输出不应重新探测")
    asyncio.run(service.deliver(current(store,target)))
    assert current(store,target)["status"]=="pending",current(store,target)
    emit(store,job,"segment_quality_warning",STARTED+300,segment_index=1,flag="low_frame_rate")
    asyncio.run(service.deliver(current(store,target)))
    assert len(platform.tasks)==1,current(store,target)
    manifest=yaml.safe_load(Path(store.row("SELECT manifest_path FROM deliveries")["manifest_path"]).read_bytes())
    assert [Path(x["path"]).name for x in manifest["assets"]["videos"]]==["001.mp4"]
    warn(store,job,1,"identity_mismatch")
    assert "仅查询原单" in current(store,target)["problem"]
    assert len(platform.tasks)==1


@pytest.mark.parametrize("recover", [True, False])
def test_risk_during_hardlink_requires_fresh_evidence(delivery, valid_media, monkeypatch, recover):
    store,target,root,platform,_ = delivery
    job=add_job(store,target,room(),STARTED)
    f=start(store,job,capture(store,job,root),valid_media,1)
    handoff(store,job,f)
    assert step(store,job,1,STARTED+4)["phase"]=="validated"
    observe(store,job,"suspect",2,1,"unconfirmed")
    warn(store,job,1)
    row=step(store,job,1,STARTED+5)
    assert row["phase"]=="validated" and row["detail"]==segment_checks.AWAIT_IDENTITY, row
    assert not platform.tasks
    if recover:
        observe(store,job,"sample",6,2)
        observe(store,job,"recovered",7,3)
    else:
        observe(store,job,"suspect",6,2,"mismatch")
        warn(store,job,1,"identity_mismatch")
    finish(store,target,job)
    with closing(Store(store.path)) as restarted:
        final=archive(restarted,job,1)
        assert final["phase"]==("staged" if recover else "held"), final
        assert final["attempt"]==1
        consolidate(restarted)
        vol = restarted.row("SELECT * FROM simulator_volumes WHERE target_id=? AND volume_index=1", (target,))
        assert vol and vol["state"] == ("published" if recover else "review_saved")
        assert Path(vol["file_path"]).is_file()


@pytest.mark.parametrize("seconds,complete",[(17.6,True),(60,True),(60.01,False),(65,False),(300,False)])
def test_offline_identity_independent_of_tail_cover(delivery,valid_media,seconds,complete):
    store,target,root,platform,services=delivery
    job=add_job(store,target,room(),STARTED)
    f=start(store,job,capture(store,job,root),valid_media,1)
    observe(store,job,"suspect",2,1,"unconfirmed")
    warn(store,job,1)
    handoff(store,job,f,ending="unconfirmed",reason="video_frozen",
            tail=dict(reason="video_frozen",last_media_at=STARTED+3,last_media_mono=103))
    with store.transaction() as db:
        db.execute("INSERT INTO tail_room_checks VALUES(?,?,?,?,?)",
                   (job,STARTED+2,STARTED+4,STARTED+3+seconds,103+seconds))
    finish(store,target,job,"anchor_offline")
    row=archive(store,job,1)
    assert row["phase"]=="staged" and (row["status"]=="finished")==complete,row
    assert complete or "末尾可能漏录" in row["reason"]
    consolidate(store)
    _,service=services()
    for _ in range(2):
        asyncio.run(service.deliver(current(store,target)))
    assert len(platform.tasks)==1,current(store,target)


def choice_scene(delivery,media,n=3,bad=None):
    store,target,root,platform,services=delivery
    store.save_posting_settings(target,False)
    job=add_job(store,target,room(),STARTED)
    directory=capture(store,job,root)
    for index in range(1,n+1):
        f=start(store,job,directory,media,index)
        if index==bad:
            warn(store,job,index,"identity_mismatch")
        handoff(store,job,f)
    finish(store,target,job)
    for index in range(1,n+1):
        row=archive(store,job,index)
        assert row["phase"]==("held" if index==bad else "staged"),row
    consolidate(store)
    key=target,current(store,target)["session_key"]
    uploads,_=services()
    view,_,_=selection(uploads,key)
    body=dict(session_key=key[1],request_id=uuid4().hex,version=view["version"],snapshot=view["snapshot"],
              action="submit",selected=[i["number"] for i in view["items"] if i["selectable"]],
              account_id=BINDING["account"]["id"],remote_user_id=BINDING["account"]["remote_user_id"],
              deployment=BINDING["deployment"],category_id=BINDING["category_id"])
    return uploads,key,body,job


@pytest.mark.parametrize("uid,stopped,allowed", [("9001", 4, True), ("9001", 6, False), ("9901", 4, False)])
def test_switch_requires_old_capture_stopped_before_new_room(delivery, valid_media, uid, stopped, allowed):
    store,target,root,platform,services=delivery
    old=add_job(store,target,room(),STARTED)
    f=start(store,old,capture(store,old,root),valid_media,1)
    handoff(store,old,f)
    assert step(store,old,1,STARTED+3)["phase"]=="validated"
    new=ResolvedRoom("live-a",RoomStatus.LIVE,"1300",None,"新场",uid)
    observe_room(store,target,new,STARTED+5)
    emit(store,old,"capture_session",STARTED+6,action="stopped",generation_id=1,
         capture_stopped_at=STARTED+stopped)
    finish_worker(store,old,STARTED+7)
    assert current(store,target)["status"]=="waiting_archive"
    with store.transaction() as db:
        db.execute("UPDATE recording_sessions SET title_step='done' WHERE first_job_id=?",(old,))
    next_job=add_job(store,target,new,STARTED+8)
    assert archive(store,old,1)["phase"]=="staged"
    consolidate(store)
    session=current(store,target)
    assert session["status"]==("checking" if allowed else "review"),session
    if allowed:
        _,service=services()
        for _ in range(2):
            asyncio.run(service.deliver(current(store,target)))
    else:
        assert "未确认旧场下播" in session["problem"]
    assert len(platform.tasks)==int(allowed)
    new_row=store.row("SELECT * FROM jobs WHERE id=?",(next_job,))
    assert new_row["status"]=="starting" and new_row["session_key"]!=session["session_key"]


def test_nine_of_ten_manual_choice_restart(delivery,valid_media):
    store,target,_,platform,services=delivery
    uploads,key,body,job=choice_scene(delivery,valid_media,10,4)
    assert not platform.tasks and not store.rows("SELECT * FROM deliveries")
    # T169：第 4 片录错房触发坏片切卷，1..3 合为 001.mp4，4 占位 002-待核对，5..10 合为 003.mp4
    assert body["selected"]==[1,3]
    with pytest.raises(BridgeError):
        confirm_selection(uploads,key,dict(body,selected=[1,2,3]),BINDING)
    result=confirm_selection(uploads,key,body,BINDING)
    assert result["excluded"][0]["number"]==2 and "录错房" in result["excluded"][0]["reason"]
    with closing(Store(store.path)) as ledger:
        restored,service=services(ledger=ledger)
        with ledger.read_snapshot() as db:
            assert restored.store.previous_choice(db,key,body)==result
            with pytest.raises(BridgeError):
                restored.store.previous_choice(db,key,dict(body,selected=[1]))
        for _ in range(2):
            asyncio.run(service.deliver(current(ledger,target)))
        assert len(platform.tasks)==1,current(ledger,target)
        assert not ledger.row("SELECT enabled FROM posting_settings")["enabled"]
        row=ledger.row("SELECT * FROM deliveries")
        manifest=yaml.safe_load(Path(row["manifest_path"]).read_bytes())
        assert [Path(i["path"]).stem for i in manifest["assets"]["videos"]]==["001","003"]
        assert len(ledger.rows("SELECT * FROM delivery_assets"))==2


@pytest.mark.parametrize("change",["仅保留","停投","换文件","旧页面","迟到冲突","普通提示"])
def test_choice_keeps_latest_decision(delivery,valid_media,change):
    store,target,_,platform,services=delivery
    uploads,key,body,job=choice_scene(delivery,valid_media,2)
    if change=="仅保留":
        body.update(action="keep",selected=[])
        assert not confirm_selection(uploads,key,body,None)["arrangement_id"]
        store.save_posting_settings(target,True,BINDING)
        assert not store.rows("SELECT * FROM deliveries")
        with pytest.raises(BridgeError):
            selection(uploads,key)
        return
    if change=="旧页面":
        store.save_posting_settings(target,True,BINDING)
        with pytest.raises(BridgeError):
            confirm_selection(uploads,key,body,BINDING)
        return
    confirm_selection(uploads,key,body,BINDING)
    _,service=services()
    asyncio.run(service.deliver(current(store,target)))
    if change=="停投":
        store.save_posting_settings(target,False)
    if change=="换文件":
        path=Path(store.row("SELECT file_path FROM simulator_volumes WHERE volume_index=1")["file_path"])
        path.rename(path.with_suffix(".saved"))
        shutil.copyfile(valid_media,path)
    if change=="迟到冲突":
        warn(store,job,2,"identity_mismatch")
    if change=="普通提示":
        emit(store,job,"segment_quality_warning",STARTED+222,segment_index=2,flag="static_picture")
    asyncio.run(service.deliver(current(store,target)))
    assert len(platform.tasks)==int(change=="普通提示"),current(store,target)
