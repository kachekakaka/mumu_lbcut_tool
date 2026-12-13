"""用真实文件和重开的 SQLite 验证场内编号、无覆盖及中断原片。"""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.orchestrator import recording_archive as archive
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.storage import Store
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from console_helpers import DeferredQueries
from test_session_deliveries import STARTED, add_job, capture, current, finish_clip, finish_worker, room, start_clip


def segment(store, job, directory, number, at):
    path = directory / f"part_{number:06d}.mp4"
    start_clip(store, job, number, path, at)
    finish_clip(store, job, number, path, at + 1)
    return path


@pytest.mark.parametrize("ending", ["no_start", "no_terminal", "terminal"])
def test_recover_third_clip_and_resume_same_session_after_midnight(tmp_path, ending):
    database, root = tmp_path / "data.sqlite3", tmp_path / "录像 盘"
    store = Store(database)
    target = store.add_target("live-a")
    job = add_job(store, target, room(), STARTED - 5)
    directory = capture(store, job, root)
    for index in (1, 2):
        segment(store, job, directory, index, STARTED + index * 2)
    archive.publish(store)
    third = directory / "part_000003.mp4"
    original = b"\0\0\0\0sample raw third clip\x80"
    third.write_bytes(original)
    if ending != "no_start":
        start_clip(store, job, 3, third, STARTED + 9)
    if ending == "terminal":
        finish_clip(store, job, 3, third, STARTED + 10)
    uncertain = directory / "part_000005.mp4"
    uncertain.write_bytes("未识别".encode("utf-8"))
    store.close()

    store = Store(database)
    for _ in range(2):
        archive.recover_unfinished(store, job, STARTED + 11)
        store.finish_worker(job, STARTED + 11, 20)
        archive.publish(store)
    session = Path(current(store, target)["recording_directory"])
    third_name = "003.mp4" if ending == "terminal" else "003-中断.mp4"
    assert sorted(path.name for path in session.glob("*.mp4")) == ["001.mp4", "002.mp4", third_name]
    assert (session / third_name).read_bytes() == original
    assert not third.exists() and uncertain.exists()
    next_day = STARTED + 6 * 3600
    retry = add_job(store, target, room(), next_day)
    segment(store, retry, capture(store, retry, root, first_media=next_day), 1, next_day)
    archive.publish(store)
    assert Path(current(store, target)["recording_directory"]) == session
    assert (session / "004.mp4").is_file()
    store.close()


@pytest.mark.parametrize("destination", ["absent", "same_file", "collision"])
def test_replay_archive_intent_never_replaces_destination(tmp_path, destination):
    database, root = tmp_path / "data.sqlite3", tmp_path / "录像"
    store = Store(database)
    target = store.add_target("live-a")
    job = add_job(store, target, room(), STARTED)
    source = segment(store, job, capture(store, job, root), 1, STARTED)
    archive.prepare(store)
    clip = archive.location(store, job, 1)
    final = Path(clip["archive_path"])
    assert clip["archive_state"] == "pending" and source.is_file()
    if destination == "same_file":
        final.hardlink_to(source)
    elif destination == "collision":
        final.write_bytes(b"existing")
    store.close()

    store = Store(database)
    archive.publish(store)
    archive.publish(store)
    clip = archive.location(store, job, 1)
    assert clip["session_index"] == 1
    if destination == "collision":
        assert clip["archive_state"] == "pending" and source.is_file()
        finish_worker(store, job, STARTED+2)
        archive.publish(store)
        clip = archive.location(store, job, 1)
        assert clip["archive_state"] == "pending" and clip["file_path"] is None
        assert final.read_bytes() == b"existing"
        final.rename(final.with_suffix(".occupied"))
        archive.publish(store)
        assert archive.location(store, job, 1)["archive_state"] == "archived"
        assert final.read_bytes() == b"synthetic clip" and not source.exists()
    else:
        assert clip["archive_state"] == "archived" and not source.exists()
        assert final.read_bytes() == b"synthetic clip"
    store.close()


def test_same_name_same_minute_and_rename_keep_distinct_directories(tmp_path):
    store = Store(tmp_path / "data.sqlite3")
    root = tmp_path / "录像"
    root.mkdir()
    (root / "_CON").mkdir()
    first = store.add_target("live-a")
    second = store.add_target("live-b")

    def make(target, room_id, uid, nickname, at):
        web_rid = store.row("SELECT raw FROM targets WHERE id=?", (target,))["raw"]
        observed = ResolvedRoom(web_rid, RoomStatus.LIVE, room_id, None, nickname, uid)
        job = add_job(store, target, observed, at)
        segment(store, job, capture(store, job, root, first_media=at), 1, at)
        archive.publish(store)
        finish_worker(store, job, at + 2)
        return Path(current(store, target)["recording_directory"])

    a = make(first, "1200", "9001", "CON", STARTED)
    b = make(second, "1300", "9002", "con", STARTED)
    (a.parent / "2026-11-20_2009_1400").mkdir()
    c = make(first, "1400", "9001", "改名了", STARTED + 10)
    assert a.parent.name == "_CON-2" and b.parent.name == "_con-3"
    assert a.name == "2026-11-20_2009_1200"
    assert a.parent == c.parent and c.name == "2026-11-20_2009_1400-2"
    assert (root / "_CON").is_dir()
    store.close()


def test_published_file_disappears_before_staging_release(tmp_path):
    store = Store(tmp_path/'state.db')
    try:
        job = add_job(store, store.add_target('live-a'), room(), STARTED)
        source = segment(store, job, capture(store, job, tmp_path/'原盘'), 1, STARTED)
        archive.prepare(store)
        final = Path(archive.location(store, job, 1)['archive_path'])
        final.hardlink_to(source)
        with store.transaction() as db:
            db.execute("UPDATE segments SET archive_state='published',file_path=?", (str(final),))
        final.unlink()
        archive.publish(store)
        assert source.is_file() and archive.location(store, job, 1)['file_path'] is None
        archive.publish(store)
        assert final.read_bytes() == b'synthetic clip' and not source.exists()
    finally:
        store.close()


def test_aborted_file_actions_follow_archive_even_with_old_list(tmp_path, monkeypatch):
    import requests
    from console_helpers import live_http
    from test_session_deliveries import emit

    store = Store(tmp_path / "data.sqlite3")
    root = tmp_path / "录像"
    revealed = []
    monkeypatch.setattr("src.orchestrator.api.reveal_in_file_manager",
                        lambda path, *, is_file: revealed.append((path, is_file)))
    try:
        target = store.add_target("live-a")
        job = add_job(store, target, room(), STARTED)
        source = capture(store, job, root) / "part_000001.mp4"
        start_clip(store, job, 1, source, STARTED)
        emit(store, job, "segment_aborted", STARTED+1, segment_index=1, file_path=str(source),
             room_identity_status="verified", reason="file_progress_stalled")
        with live_http(store, root) as base:
            item = requests.get(base+"/api/segment-groups",timeout=5).json()["items"][0]["segments"][0]
            assert item["file_hint"] == "待归档" and item["status"] == "aborted"
            url = f"{base}/api/segments/{job}/1"
            def locate(expected):
                assert requests.get(url+"/file",timeout=5).json()["file_path"] == str(expected)
                assert requests.post(url+"/open-folder",json={},timeout=5).json()["revealed"]
                assert revealed[-1] == (expected, True)
            locate(source)
            finish_worker(store, job, STARTED+2)
            archive.publish(store)
            final = Path(archive.location(store, job, 1)["archive_path"])
            assert not source.exists()
            locate(final)
            final.rename(final.with_suffix(".moved"))
            assert requests.get(url+"/file",timeout=5).status_code == 404
            assert requests.post(url+"/open-folder",json={},timeout=5).status_code == 404
            final.write_bytes(b"unrelated recording")
            assert requests.get(url+"/file",timeout=5).status_code == 409
            assert requests.post(url+"/open-folder",json={},timeout=5).status_code == 409
            assert len(revealed) == 2
    finally:
        store.close()


def test_replay_waits_for_old_writer_and_uses_saved_normal_terminal_event(tmp_path):
    database, root = tmp_path / "data.sqlite3", tmp_path / "录像"
    store = Store(database)
    target = store.add_target("live-a")
    job = add_job(store, target, room(), STARTED)
    directory = capture(store, job, root)
    source = directory / "part_000001.mp4"
    start = start_clip(store, job, 1, source, STARTED)
    end = {**start, "event": "segment_finished", "event_id": job + ":2", "event_seq": 2,
           "timestamp": STARTED + 1, "duration_sec": 1, "is_final": True}
    journal = tmp_path / "worker.ndjson"
    journal.write_text("".join(json.dumps(e, ensure_ascii=False) + "\n" for e in (start, end)), encoding="utf-8")
    with store.transaction() as db:
        db.execute("UPDATE jobs SET event_log_path=? WHERE id=?", (str(journal), job))
    store.close()

    store = Store(database)
    clock, process = [STARTED + 2], ["alive"]
    scheduler = Scheduler(store, root, auto_scan=False, query_executor=DeferredQueries(),
                          pool=SimpleNamespace(refresh=lambda: []), clock=lambda: clock[0],
                          process_probe=lambda _: process[0])
    try:
        scheduler._watch_old_workers()
        assert not scheduler._replays and source.is_file()
        archive.prepare(store)
        assert not list(Path(current(store, target)["recording_directory"]).glob("*.mp4"))
        process[0] = "absent"
        clock[0] += 3
        scheduler._watch_old_workers()
        scheduler._finish_orphan(store.row("SELECT * FROM jobs WHERE id=?", (job,)))
        scheduler._media_repairs[job][0].result(timeout=5)
        scheduler._collect()
        archive.publish(store)
        archive.publish(store)
        final = Path(current(store, target)["recording_directory"]) / "001.mp4"
        assert final.read_bytes() == b"synthetic clip"
        assert not source.exists() and not final.with_name("001-中断.mp4").exists()
    finally:
        scheduler.close()
        store.close()


@pytest.mark.parametrize("readable", [True, False])
def test_orphan_fragment_repair_before_publication(tmp_path, media_tools, valid_media, readable):
    import subprocess
    store = Store(tmp_path/"state.db")
    try:
        target = store.add_target("live-a")
        job = add_job(store, target, room(), STARTED)
        directory = capture(store, job, tmp_path/"录像")
        record = directory/"capture.json"
        record.write_text(json.dumps(dict(json.loads(record.read_text("utf8")), media_format="fragmented_mp4")), "utf8")
        path = directory/"part_000001.mp4"
        start_clip(store, job, 1, path, STARTED)
        subprocess.run([media_tools.ffmpeg,"-v","error","-y","-stream_loop","3","-i",valid_media,
                        "-c","copy","-movflags","+empty_moov+frag_keyframe",path],check=True,timeout=15)
        data = path.read_bytes()
        cut = data.rindex(b'mdat') if readable else data.index(b'mdat')
        path.write_bytes(data[:cut+12])
        pending = archive.recover_unfinished(store,job,STARTED+20)
        assert list(pending) == [path]
        assert not archive.location(store,job,1)['file_path']
        from test_media_queue import step
        archive.prepare_interrupted_files(store,job,STARTED+20,pending)
        assert path.read_bytes() == data[:cut+12]
        step(store,job,1,STARTED+21)
        archive.recover_unfinished(store,job,STARTED+20)
        store.finish_worker(job,STARTED+20,30)
        for _ in range(2):
            archive.recover_unfinished(store,job,STARTED+20)
            archive.publish(store)
        row = archive.location(store,job,1)
        if readable:
            assert row['archive_state']=='archived'
            final = Path(row['file_path'])
            assert path.read_bytes() == data[:cut+12] and final.read_bytes() != path.read_bytes()
            assert final.name == '001-中断.mp4' and list(final.parent.glob('*.mp4'))==[final]
        else:
            assert row['archive_state']=='review_saved' and not row['file_path']
            assert Path(row['archive_path']).read_bytes()==data[:cut+12] and not path.exists()
    finally:
        store.close()


def test_review_files_share_notice_across_frozen_session_keys(tmp_path):
    from src.orchestrator import recording_review
    store = Store(tmp_path/'work.db')
    try:
        target = store.add_target('live-a')
        for i in range(2):
            job = add_job(store, target, room(), STARTED + i * 30)
            review_clip(store, job, capture(store, job, tmp_path/'recordings'), 1)
            finish_worker(store, job, STARTED + i * 30 + 10)
            archive.publish(store)
            # 补录使用另一内部键，目录仍由录像根、UID 和房号确定。
            with store.transaction() as db:
                db.execute("UPDATE targets SET session_key='room:1200:next' WHERE id=?", (target,))
        archive.publish(store)
        notes = list(tmp_path.rglob(recording_review.SUMMARY))
        assert len(notes) == 1
        text = notes[0].read_text('utf8')
        assert text.count('第 001 片') == text.count('第 002 片') == 1
        assert {r['archive_state'] for r in store.rows('SELECT * FROM segments')} == {'review_saved'}
    finally:
        store.close()


def review_clip(store, job, directory, index):
    from test_session_deliveries import emit
    raw = directory / f'part_{index:06d}.mp4'
    start_clip(store, job, index, raw, STARTED+index)
    emit(store, job, 'segment_aborted', STARTED+index+1, segment_index=index,
         file_path=str(raw), generation_id=1, room_identity_status='unconfirmed',
         reason='runtime_left_live_page', decoded_file=archive.identity(raw))
    return raw


@pytest.mark.parametrize('fault', ['说明被占用', '清暂存失败', '待核对同名文件', '链接后目的文件消失'])
def test_review_reopen_and_release_only_after_summary_and_ledger(tmp_path, monkeypatch, fault):
    from src.orchestrator import recording_review
    from src.orchestrator.queries import Queries
    from test_session_deliveries import emit
    database, root = tmp_path/'ledger.db', tmp_path/'recordings'
    store = Store(database)
    try:
        target = store.add_target('live-a')
        job = add_job(store, target, room(), STARTED)
        directory = capture(store, job, root)
        first, second = [review_clip(store, job, directory, i) for i in (1,2)]
        finish_worker(store, job, STARTED+8)
        archive.prepare(store)
        dest = Path(archive.location(store,job,1)['archive_path'])
        note = dest.parent.parent / recording_review.SUMMARY
        with monkeypatch.context() as m:
            if fault == '说明被占用':
                note.write_text('人工说明', encoding='utf8')
            elif fault == '清暂存失败':
                unlink = Path.unlink
                def locked(path, *args, **kwargs):
                    if path == first:
                        assert note.is_file() and archive.location(store,job,1)['archive_state']=='review_published'
                        raise PermissionError('暂存文件占用')
                    return unlink(path,*args,**kwargs)
                m.setattr(Path,'unlink',locked)
            elif fault == '待核对同名文件':
                dest.parent.mkdir()
                dest.write_bytes(b'other file')
            else:
                dest.parent.mkdir()
                dest.hardlink_to(first)
                with store.transaction() as db:
                    db.execute("UPDATE segments SET archive_state='review_published' WHERE segment_index=1")
                dest.unlink()
            archive.publish(store)
        assert first.is_file()
        if fault == '待核对同名文件':
            assert dest.read_bytes()==b'other file' and archive.location(store,job,1)['archive_state']=='review_pending'
            dest.rename(dest.with_suffix(".occupied"))
        if fault == '说明被占用':
            assert note.read_text('utf8')=='人工说明' and first.samefile(dest)
            note.unlink()
        store.close()
        store = Store(database)
        for _ in range(2):
            archive.publish(store)
        assert not first.exists() and not second.exists() and dest.read_bytes()==b'synthetic clip'
        summary = note.read_text('utf8')
        assert summary.count('第 001 片')==summary.count('第 002 片')==1
        assert '片头 00:00' in summary
        query = Queries(store)
        assert query.segment(job,1)['file_path']==str(dest)
        emit(store,job,'segment_quality_warning',STARTED+9,segment_index=1,generation_id=1,
             flag='identity_unconfirmed',position_kind='media',offset_sec=.75)
        archive.publish(store)
        assert '00:00.750' in note.read_text('utf8') and note.read_text('utf8').count('第 001 片')==1
    finally:
        store.close()


@pytest.mark.parametrize('change', ['采集台账','文件替换','场次归属','准备后换采集','准备后测量冲突'])
def test_review_without_source_ownership_leaves_original_in_place(tmp_path, change):
    store = Store(tmp_path/'ledger.db')
    try:
        target = store.add_target('live-a')
        job = add_job(store,target,room(),STARTED)
        directory = capture(store,job,tmp_path/'recordings')
        raw = review_clip(store,job,directory,1)
        if change.startswith('准备后'):
            archive.prepare(store)
            assert archive.location(store,job,1)['archive_state'] == 'review_pending'
        if change in ('采集台账','准备后换采集'):
            record = directory/'capture.json'
            data = json.loads(record.read_text('utf8'))
            if change=='采集台账':
                data['anchor_uid']='other'
            else:
                data['generation']=2
            record.write_text(json.dumps(data),encoding='utf8')
        elif change == '准备后测量冲突':
            from test_session_deliveries import emit
            emit(store,job,'segment_measured',STARTED+4,segment_index=1,generation_id=1,
                 file_path=str(raw),decoded_file=[1,2,3,4],duration_sec=1,file_size_mb=1)
        elif change == '文件替换':
            raw.write_bytes(b'different bytes')
        else:
            with store.transaction() as db:
                db.execute("UPDATE recording_sessions SET room_id='other'")
        finish_worker(store,job,STARTED+5)
        archive.publish(store)
        assert raw.is_file() and archive.location(store,job,1)['archive_state']=='review'
        assert not list((tmp_path/'recordings').rglob('待核对说明.txt'))
    finally:
        store.close()


def test_scheduler_archives_review_and_old_file_action_follows_it(tmp_path, monkeypatch):
    import requests
    from console_helpers import live_http
    store = Store(tmp_path/'ledger.db')
    root = tmp_path/'recordings'
    revealed = []
    monkeypatch.setattr('src.orchestrator.api.reveal_in_file_manager',
                        lambda path, *, is_file: revealed.append(path))
    scheduler = Scheduler(store,root,auto_scan=False,query_executor=DeferredQueries(),
                          pool=SimpleNamespace(refresh=lambda: []))
    try:
        job = add_job(store,store.add_target('room'),room(),STARTED)
        raw = review_clip(store,job,capture(store,job,root),1)
        with live_http(store,root) as base:
            url = f'{base}/api/segments/{job}/1'
            assert requests.get(url+'/file',timeout=5).json()['file_path']==str(raw)
            finish_worker(store,job,STARTED+3)
            scheduler._archive_tick()
            scheduler._archive_future.result(timeout=8)
            scheduler._archive_tick()
            dest = Path(archive.location(store,job,1)['archive_path'])
            assert not raw.exists() and dest.name=='001-待核对.mp4'
            assert requests.get(url+'/file',timeout=5).json()['file_path']==str(dest)
            assert requests.post(url+'/open-folder',json={},timeout=5).json()['folder_path']==str(dest.parent)
            assert revealed==[dest]
            dest.write_bytes(b'changed after release')
            assert requests.get(url+'/file',timeout=5).status_code==409
    finally:
        scheduler.close()
        store.close()


def test_new_review_position_during_summary_write_keeps_staging_until_retry(tmp_path, monkeypatch):
    from src.orchestrator import recording_review
    from test_session_deliveries import emit
    store = Store(tmp_path/'ledger.db')
    try:
        job = add_job(store,store.add_target('live-a'),room(),STARTED)
        raw = review_clip(store,job,capture(store,job,tmp_path/'recordings'),1)
        finish_worker(store,job,STARTED+5)
        write = recording_review.write_summary
        def write_then_correct(*args):
            result = write(*args)
            emit(store,job,'segment_quality_warning',STARTED+6,segment_index=1,generation_id=1,
                 flag='identity_unconfirmed',position_kind='media',offset_sec=1.25)
            return result
        with monkeypatch.context() as m:
            m.setattr(recording_review,'write_summary',write_then_correct)
            archive.publish(store)
        saved = archive.location(store,job,1)
        assert saved['archive_state']=='review_published' and raw.samefile(saved['archive_path'])
        archive.publish(store)
        assert not raw.exists() and archive.location(store,job,1)['archive_state']=='review_saved'
        assert '00:01.250' in (Path(saved['recording_directory'])/recording_review.SUMMARY).read_text('utf8')
    finally:
        store.close()
