"""交接与复验故障注入，原件全部来自临时目录。"""
from pathlib import Path
import subprocess
from types import SimpleNamespace as NS
from unittest.mock import MagicMock
import threading
import pytest

from src.worker import continuous_session as capture, segment_verifier as media
from src.worker.executor import CommandTimeoutError


@pytest.mark.parametrize("count,closing", [(3, False), (6, False), (2, True)])
def test_recorder_does_not_wait_for_media(tmp_path, monkeypatch, count, closing):
    c = MagicMock(current_generation_id=1, current_segment_index=0, _highest_segment_index=0,
                  runtime_identity=None, target_room_id="123", target_uid="567")
    c.config = NS(job_id="test", session_key="567:123", segment_duration_sec=30)
    session = capture.ContinuousSession(c, "", None, None, NS(ffprobe="probe"))
    session.epoch_ended = True
    pieces = []
    for index in range(1, count + 1):
        path = tmp_path / f"part_{index:06d}.mp4"
        path.write_bytes(b"raw")
        pieces.append(NS(index=index, path=path, closed=True, start_pts=(index-1)*30, end_pts=index*30))
    session.pipe = NS(media_time=lambda: count*30, fragment_updates=lambda full: pieces,
                      is_recording=lambda: False)
    blocked = threading.Event()
    def validate(path, *args, **kwargs):
        if path == pieces[0].path:
            blocked.wait(2)
        return True, path, media.SegmentValidationResult(True, True, True)
    monkeypatch.setattr(capture, "finalize_segment", validate)
    try:
        session.sync(ending=True, final=True)
        if closing:
            thread = threading.Thread(target=session.close)
            thread.start()
            thread.join(.25)
            assert not thread.is_alive()
        delivered = [call.args[0] for call in c.emitter.emit.call_args_list
                     if call.args[0].event == "segment_handed_off"]
        assert [item.segment_index for item in delivered] == list(range(1, count+1))
        assert delivered[-1].is_final and not session.pending
        assert all(item.path.read_bytes() == b"raw" for item in pieces)
    finally:
        blocked.set()
        if closing:
            thread.join(3)
        session.close()


def test_probe_timeout_kept_if_cleanup_also_fails(tmp_path, valid_media, media_tools, monkeypatch):
    raw = tmp_path / "part_000002.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-i", valid_media, "-c", "copy",
                    "-movflags", "+empty_moov+frag_keyframe", raw], check=True, timeout=15)
    original = raw.read_bytes()
    run, unlink = media.run_command, Path.unlink
    def slow(cmd, **kwargs):
        if "-show_entries" in cmd:
            raise CommandTimeoutError(cmd, kwargs["timeout"])
        return run(cmd, **kwargs)
    def locked(path, **kwargs):
        if path.suffix == ".tmp":
            raise PermissionError(13, "副本被占用", str(path), 32)
        return unlink(path, **kwargs)
    monkeypatch.setattr(media, "run_command", slow)
    monkeypatch.setattr(Path, "unlink", locked)
    ok, _, result = media.finalize_segment(raw, raw, media_tools.ffprobe, timeout=13, fragmented=True)
    assert not ok and raw.read_bytes() == original
    assert "超时" in result.reject_reason and "13" in result.reject_reason
    assert result.failure["kind"] == "timeout" and result.cleanup["code"] == 32


@pytest.mark.parametrize("case",["summary","credentials","config"])
def test_secondary_cleanup_cannot_hide_save_failure(tmp_path,monkeypatch,case):
    from src.companion.archive_writer import _atomic_write_json
    from src.companion.config import save_companion_config, CompanionConfig
    from src.companion.credentials import CredentialStore
    import os
    def collision(*args,**kw):
        raise PermissionError(13,"替换失败")
    def busy(*args,**kw):
        raise PermissionError(13,"文件占用")
    monkeypatch.setattr(os,"replace",collision)
    monkeypatch.setattr(Path,"unlink",busy)
    with pytest.raises(PermissionError,match="替换失败") as caught:
        if case=="summary":
            _atomic_write_json(tmp_path/"meta.json",{"title":"样本"})
        elif case=="credentials":
            CredentialStore(tmp_path)._write_raw({"sample":"synthetic"})
        else:
            save_companion_config(tmp_path, CompanionConfig())
    assert "临时文件清理失败" in caught.value.__notes__[0]


@pytest.mark.parametrize("text,resource,warn",[
    ("登录已失效，请重新登录","android:id/message",True),
    ("登录后体验更多功能","android:id/message",False),
    ("登录已失效，请重新登录","chat_message",False),
    ("直播间礼物","gift_panel",False)])
def test_expiry_popup_and_web_credential_are_separate(tmp_path,monkeypatch,valid_media,text,resource,warn):
    from worker_harness import build_worker
    from src.worker.popup_bypasser import PopupBypasser
    from test_companion_capture import _capture_env, HttpResponse, GateError, PreparedRequest
    import asyncio
    h=build_worker(monkeypatch,tmp_path,valid_media,total=2,segment=10)
    xml=f'<hierarchy><node package="com.ss.android.ugc.aweme" resource-id="{resource}" text="{text}"/></hierarchy>'
    adb=NS(on_account_expired=h.controller._account_expired,
           run_adb=lambda *a,**kw:NS(exit_code=0,stdout=xml))
    async def scenario():
        manager,_,transport=_capture_env(tmp_path/"companion")
        async def unauthorized(req):
            PopupBypasser(adb).get_ui_dump()
            PopupBypasser(adb).get_ui_dump()
            return HttpResponse(401,{},b"")
        transport.http_handler=unauthorized
        try:
            with pytest.raises(GateError):
                await manager.gate.http_get(PreparedRequest("https://example.test",{}))
            assert manager.gate.is_credential_invalid
        finally:
            manager.store.close()
    asyncio.run(scenario())
    assert h.controller.run()==0
    assert sum(e["event"]=="account_expired" for e in h.events()) == int(warn)
    assert any(e["event"]=="segment_finished" for e in h.events())
