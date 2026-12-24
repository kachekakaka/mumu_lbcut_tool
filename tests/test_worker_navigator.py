"""Worker 页面导航与身份取证单元测试。"""
from pathlib import Path
from src.worker.navigator import LIVE_COMPONENT, WorkerNavigator

FOREGROUND = (Path(__file__).parent / 'fixtures/input_live_focus.txt').read_text('utf8')


def test_profile_entry_is_clicked_once_and_sheet_avatar_is_opened_without_second_dump(monkeypatch):
    import numpy as np
    import time
    from src.worker.navigator import WorkerNavigator

    # 本用例覆盖资料卡回退路径，只读一次 Fragment 参数，焦点序列不被重读消耗。
    monkeypatch.setattr("src.worker.navigator.FAST_IDENTITY_TRIES", 1)
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav._navigation_generation = 4
    nav._profile_entry_clicked_generation = None
    nav.adb_client = object()
    activities = iter([
        "com.ss.android.ugc.aweme.live.LivePlayActivity",
        "com.ss.android.ugc.aweme.profile.ui.UserProfileActivity",
        "com.ss.android.ugc.aweme.live.LivePlayActivity",
    ])
    nav.get_current_focus_activity = lambda: next(activities, "com.ss.android.ugc.aweme.live.LivePlayActivity")
    h,w=1920,1080
    live=np.full((h,w,3),20,dtype=np.uint8)
    sheet=live.copy();sheet[int(.27*h):,:,:]=255
    sheet[int(.29*h):int(.38*h),int(.07*w):int(.22*w),:]=[120,130,140]
    frames=iter([live,sheet])
    nav._capture_frame_array=lambda:next(frames)
    nav._navigation_sleep=lambda *args:True
    nav.dismiss_live_overlay=lambda *args,**kwargs:True
    normal='<hierarchy><node package="com.ss.android.ugc.aweme" resource-id="com.ss.android.ugc.aweme:id/apz" clickable="true" bounds="[36,98][495,206]"><node package="com.ss.android.ugc.aweme" resource-id="com.ss.android.ugc.aweme:id/avatar_container" bounds="[36,98][144,206]" /><node package="com.ss.android.ugc.aweme" resource-id="com.ss.android.ugc.aweme:id/user_name" bounds="[150,109][348,161]" /></node></hierarchy>'
    class Reader:
        calls=0
        def __init__(self,adb): self.deadline=None; self.dump_timeout_sec=12
        def get_ui_dump(self): self.calls+=1; return normal
    monkeypatch.setattr("src.worker.popup_bypasser.PopupBypasser",Reader)
    before="topResumedActivity=ActivityRecord{live u0 com.ss.android.ugc.aweme/.live.LivePlayActivity t41}"
    after="* Hist #1: ActivityRecord{profile u0 com.ss.android.ugc.aweme/.profile.ui.UserProfileActivity t41} Intent { dat=aweme://user/profile?uid=123&room_id=900&anchor_id=123&previous_page=live }\n"+before
    dumps=iter([before,after]); calls=[]
    def adb(*args,**kwargs):
        calls.append(args)
        if args[:4]==("shell","dumpsys","activity",LIVE_COMPONENT): return ''
        if args[:4]==("shell","dumpsys","activity","activities"): return next(dumps)
        return ""
    nav._adb=adb
    result=nav.observe_live_room(time.monotonic()+30,lambda:False)
    taps=[c for c in calls if c[:3]==("shell","input","tap")]
    assert result.anchor_uid=="123" and result.room_id=="900"
    assert len(taps)==2
    assert taps[0][3:]==("90","152")
    assert taps[1][3:]==("151","643")



def test_live_fragment_fast_path_skips_uiautomator_and_all_ui_taps():
    import time
    from src.worker.navigator import WorkerNavigator
    nav=WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline=None
    nav.get_current_focus_activity=lambda:'com.ss.android.ugc.aweme.live.LivePlayActivity'
    top = (
        'topResumedActivity=ActivityRecord{live u0 com.ss.android.ugc.aweme/.live.LivePlayActivity t41}\n'
        'mArguments=Bundle[{live_backend_roomid=900, live.intent.extra.USER_ID=123, '
        'live.intent.extra.ROOM_ID=900, live.intent.extra.EXTRA_ROOM_UNIQUE_KEY=900_2, '
        'is_LiveRoomFragment=true, live.intent.extra.EXTRA_COMMON_LOG=Bundle[{}]}]'
    )
    calls=[]
    nav._adb=lambda *args,**kwargs: calls.append(args) or top
    nav._capture_frame_array=lambda: (_ for _ in ()).throw(AssertionError('fast path must not capture screenshot'))
    nav.dismiss_live_overlay=lambda *args,**kwargs: (_ for _ in ()).throw(AssertionError('fast path must not mutate UI'))
    result=nav.observe_live_room(time.monotonic()+20,lambda:False)
    assert result.room_id=='900' and result.anchor_uid=='123'
    assert result.source=='live_fragment_arguments'
    assert calls==[('shell','dumpsys','activity',LIVE_COMPONENT)]

def test_live_fragment_not_ready_is_reread_before_profile_fallback(monkeypatch):
    import time
    from src.worker.navigator import WorkerNavigator
    nav=WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline=None
    nav.get_current_focus_activity=lambda:'com.ss.android.ugc.aweme.live.LivePlayActivity'
    sleeps=[]
    nav._navigation_sleep=lambda seconds,*args: sleeps.append(seconds) or True
    top=('mArguments=Bundle[{live_backend_roomid=900, live.intent.extra.USER_ID=123, '
         'is_LiveRoomFragment=true}]')
    reads=iter(['', '', top])
    calls=[]
    nav._adb=lambda *args,**kwargs: calls.append(args) or next(reads)
    nav._capture_frame_array=lambda: (_ for _ in ()).throw(AssertionError('must not fall back while rereading'))
    monkeypatch.setattr("src.worker.popup_bypasser.PopupBypasser",
                        lambda adb: (_ for _ in ()).throw(AssertionError('must not dump UI')))
    result=nav.observe_live_room(time.monotonic()+60,lambda:False)
    assert (result.room_id,result.anchor_uid,result.source)==('900','123','live_fragment_arguments')
    assert calls==[('shell','dumpsys','activity',LIVE_COMPONENT)]*3
    assert sleeps==[1.0,1.0]


def test_live_fragment_reread_stops_when_live_page_left():
    import time
    from src.worker.navigator import WorkerNavigator
    nav=WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline=None
    focus=iter(['com.ss.android.ugc.aweme.live.LivePlayActivity','com.ss.android.ugc.aweme.main.MainActivity'])
    nav.get_current_focus_activity=lambda:next(focus,'com.ss.android.ugc.aweme.main.MainActivity')
    nav._navigation_sleep=lambda *args:True
    calls=[]
    nav._adb=lambda *args,**kwargs: calls.append(args) or ''
    result=nav.observe_live_room(time.monotonic()+60,lambda:False)
    assert result.room_id is None and result.anchor_uid is None
    assert not any(c[:3]==('shell','input','tap') for c in calls)


def test_second_observation_on_same_navigation_does_not_repeat_header_tap(monkeypatch):
    import numpy as np
    import time
    from src.worker.navigator import WorkerNavigator
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav._navigation_generation = 7
    nav._profile_entry_clicked_generation = None
    nav.adb_client = object()
    nav.get_current_focus_activity = lambda: "com.ss.android.ugc.aweme.live.LivePlayActivity"
    nav._capture_frame_array = lambda: np.zeros((1920,1080,3),dtype=np.uint8)
    nav._navigation_sleep = lambda *args: True
    dismissed=[]
    nav.dismiss_live_overlay = lambda *args,**kwargs: dismissed.append(True) or True
    taps=[]
    nav._adb = lambda *args,**kwargs: taps.append(args) or ""
    class Reader:
        def __init__(self,adb): self.deadline=None; self.dump_timeout_sec=8
        def get_ui_dump(self):
            return '<hierarchy><node package="com.ss.android.ugc.aweme" resource-id="com.ss.android.ugc.aweme:id/user_name" bounds="[150,109][348,161]" /></hierarchy>'
    monkeypatch.setattr("src.worker.popup_bypasser.PopupBypasser",Reader)
    first=nav.observe_live_room(time.monotonic()+30,lambda:False)
    second=nav.observe_live_room(time.monotonic()+30,lambda:False)
    header_taps=[x for x in taps if x[:3]==("shell","input","tap")]
    assert first.source=="anchor_card_not_ready" and second.source=="anchor_card_not_ready"
    assert len(header_taps)==1
    assert dismissed==[]  # 不在下一轮读取前关闭可能刚打开的资料卡。


def test_new_navigation_resets_profile_entry_attempt(monkeypatch):
    import time
    from src.worker.navigator import WorkerNavigator, DOUYIN_PACKAGE
    nav=WorkerNavigator.__new__(WorkerNavigator)
    nav._navigation_generation=4
    nav._profile_entry_clicked_generation=4
    nav._focus_snapshot_cache=(time.monotonic(),"com.ss.android.ugc.aweme","old.Activity")
    nav._operation_deadline=None
    nav.get_current_focus_activity=lambda:"LivePlayActivity"
    nav.get_current_focus_package=lambda:DOUYIN_PACKAGE
    nav._send_room_intent=lambda *args:True
    nav._navigation_sleep=lambda *args:True
    assert nav.navigate_route("900",None,"primary",time.monotonic()+5,lambda:False)
    assert nav._navigation_generation==5
    assert nav._profile_entry_clicked_generation is None
    assert nav._focus_snapshot_cache is None


def test_foreground_package_and_activity_share_one_short_lived_snapshot():
    from types import SimpleNamespace
    from src.worker.navigator import WorkerNavigator
    nav=WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline=None
    nav._last_adb_failed=False
    nav._focus_snapshot_cache=None
    calls=[]
    def adb(*args,**kwargs):
        calls.append(args)
        return SimpleNamespace(exit_code=0,stdout=FOREGROUND,stderr="")
    nav.adb_client=SimpleNamespace(run_adb=adb)
    assert nav.get_current_focus_activity()=="com.ss.android.ugc.aweme.live.LivePlayActivity"
    assert nav.get_current_focus_package()=="com.ss.android.ugc.aweme"
    assert len(calls)==1


def test_foreground_snapshot_is_invalidated_before_ui_mutation():
    import time
    from types import SimpleNamespace
    from src.worker.navigator import WorkerNavigator
    nav=WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline=None
    nav._last_adb_failed=False
    nav._focus_snapshot_cache=(time.monotonic(),"com.ss.android.ugc.aweme","old.Activity")
    calls=[]
    def adb(*args,**kwargs):
        calls.append(args)
        output="" if args[:3]==("shell","input","tap") else FOREGROUND
        return SimpleNamespace(exit_code=0,stdout=output,stderr="")
    nav.adb_client=SimpleNamespace(run_adb=adb)
    nav._adb("shell","input","tap","1","2")
    assert nav._focus_snapshot_cache is None
    assert nav.get_current_focus_activity()=="com.ss.android.ugc.aweme.live.LivePlayActivity"
    assert len(calls)==2



def test_profile_sheet_fallback_requires_visible_sheet_and_returns_avatar_point():
    import numpy as np
    from src.worker.navigator import WorkerNavigator
    h,w=1920,1080
    live=np.full((h,w,3),20,dtype=np.uint8)
    assert WorkerNavigator._profile_sheet_avatar_point(live) is None
    sheet=live.copy()
    sheet[int(.27*h):,:,:]=255
    sheet[int(.29*h):int(.38*h),int(.07*w):int(.22*w),:]=[120,130,140]
    assert WorkerNavigator._profile_sheet_avatar_point(sheet)==(int(.14*w),int(.335*h))


def test_profile_sheet_fallback_rejects_landscape_and_nonwhite_overlays():
    import numpy as np
    from src.worker.navigator import WorkerNavigator
    assert WorkerNavigator._profile_sheet_avatar_point(np.full((1080,1920,3),255,dtype=np.uint8)) is None
    frame=np.full((1920,1080,3),20,dtype=np.uint8)
    frame[int(.27*1920):,:,:]=[40,40,40]
    assert WorkerNavigator._profile_sheet_avatar_point(frame) is None


def test_wait_live_page_dismisses_whitelisted_popup_over_home_then_reaches_live(monkeypatch):
    """首页上叠着首次启动协议框时，先按白名单点“同意”，再等到直播页，而不是 10 秒后判定导航失败。"""
    import time
    from types import SimpleNamespace
    from src.worker.navigator import WorkerNavigator

    privacy = ('<hierarchy><node text="个人信息保护指引" bounds="[180,560][900,620]" />'
               '<node text="《用户服务协议》" bounds="[180,640][900,700]" />'
               '<node text="不同意" bounds="[440,1340][640,1400]" />'
               '<node text="同意" bounds="[120,1420][960,1520]" /></hierarchy>')
    state = {"popup": True, "home_checks": 0}
    taps = []

    def run_adb(*args, **kwargs):
        if args[:3] == ("shell", "input", "tap"):
            taps.append(args[3:]); state["popup"] = False
        out = privacy if state["popup"] and args[:2] == ("shell", "cat") else '<hierarchy><node text="推荐" bounds="[0,0][10,10]" /></hierarchy>'
        return SimpleNamespace(exit_code=0, stdout=out, stderr="")

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.adb_client = SimpleNamespace(run_adb=run_adb)
    nav._invalidate_focus_cache = lambda: None
    nav._navigation_sleep = lambda *args: True
    nav._adb = lambda *args, **kwargs: ""

    def activity():
        if state["popup"]:
            return "com.ss.android.ugc.aweme.main.MainActivity"
        state["home_checks"] += 1
        return ("com.ss.android.ugc.aweme.main.MainActivity" if state["home_checks"] < 3
                else "com.ss.android.ugc.aweme.live.LivePlayActivity")
    nav.get_current_focus_activity = activity
    assert nav.wait_live_page(time.monotonic() + 30, lambda: False) is True
    assert taps == [("540", "1470")]


def test_picture_confirmation_can_avoid_duplicate_ui_dump():
    import time
    import numpy as np
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.get_current_focus_activity = lambda: 'LivePlayActivity'
    nav.dismiss_live_overlay = lambda *args: (_ for _ in ()).throw(AssertionError('duplicate UI probe'))
    nav._navigation_sleep = lambda *args: True
    a = np.zeros((100, 100, 3), dtype=np.uint8)
    b = a.copy()
    b[20:40, 20:40] = 200
    frames = iter([a, b])
    nav._capture_frame_array = lambda: next(frames)
    assert nav.wait_live_picture(time.monotonic() + 2, lambda: False, check_overlay=False)


def test_locate_target_force_reset_first_uses_reset_route_on_attempt_one():
    from src.worker.room_locator import RoomEvidence, locate_target

    routes = []

    class FakeNav:
        last_gate_reason = ''

        def device_online(self):
            return True

        def navigate_route(self, target, web_rid, route, deadline, stop_requested):
            routes.append(route)
            return True

        def wait_live_page(self, deadline, stop_requested):
            return True

        def observe_live_room(self, deadline, stop_requested):
            return RoomEvidence('7721758316116069139', '7688736624301409338', None, 'live_fragment_arguments', None, 100.0)

        def wait_live_picture(self, deadline, stop_requested, **kwargs):
            return True

    r1 = locate_target(FakeNav(), '7721758316116069139', anchor_uid='7688736624301409338', timeout_sec=60)
    assert r1.success and routes == ['primary']

    routes.clear()
    r2 = locate_target(FakeNav(), '7721758316116069139', anchor_uid='7688736624301409338',
                       timeout_sec=60, force_reset_first=True)
    assert r2.success and routes == ['reset']


def test_dismiss_login_prompt_rechecks_focus_and_stops_on_live_or_home():
    """登录页按 BACK 回到直播页立刻停手；已不在登录页或已退回首页时绝不盲按 BACK。"""
    import time
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav._navigation_sleep = lambda *a: True
    nav._invalidate_focus_cache = lambda: None
    commands = []
    nav._adb = lambda *args, **kw: commands.append(args) or ''

    states = iter([
        {'activity': 'com.ss.android.ugc.aweme.DYLoginActivity', 'overlay': None, 'ui_available': True},
        {'activity': 'com.ss.android.ugc.aweme.live.LivePlayActivity', 'overlay': None, 'ui_available': True},
    ])
    nav.inspect_live_surface = lambda **kw: next(states)
    assert nav.dismiss_login_prompt(time.monotonic() + 10, lambda: False) is True
    assert commands == [('shell', 'input', 'keyevent', '4')]

    commands.clear()
    nav.inspect_live_surface = lambda **kw: {
        'activity': 'com.ss.android.ugc.aweme.live.LivePlayActivity', 'overlay': None, 'ui_available': True
    }
    assert nav.dismiss_login_prompt(time.monotonic() + 10, lambda: False) is True
    assert commands == []

    commands.clear()
    nav.inspect_live_surface = lambda **kw: {
        'activity': 'com.ss.android.ugc.aweme.main.MainActivity', 'overlay': None, 'ui_available': True
    }
    assert nav.dismiss_login_prompt(time.monotonic() + 10, lambda: False) is False
    assert commands == []


def test_dismiss_login_prompt_falls_back_to_whitelist_tap_after_two_backs():
    """不响应 BACK 的全屏登录页在连按 2 次 BACK 无效后，补试 1 次白名单点击“跳过”回到直播页。"""
    import time
    from types import SimpleNamespace

    login_xml = (
        '<hierarchy><node bounds="[0,0][1080,1920]">'
        '<node text="登录后体验完整功能" bounds="[180,300][900,400]" />'
        '<node text="跳过" bounds="[40,100][160,180]" clickable="true" />'
        '</node></hierarchy>'
    )
    state = {'dismissed': False}
    adb_cmds = []
    taps = []

    def run_adb(*args, **kwargs):
        if args[:3] == ('shell', 'input', 'tap'):
            taps.append(args[3:])
            state['dismissed'] = True
        out = login_xml if args[:2] == ('shell', 'cat') else ''
        return SimpleNamespace(exit_code=0, stdout=out, stderr='')

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.adb_client = SimpleNamespace(run_adb=run_adb)
    nav._navigation_sleep = lambda *a: True
    nav._invalidate_focus_cache = lambda: None
    nav._adb = lambda *args, **kw: adb_cmds.append(args) or ''
    nav.inspect_live_surface = lambda **kw: (
        {'activity': 'com.ss.android.ugc.aweme.live.LivePlayActivity', 'overlay': None, 'ui_available': True}
        if state['dismissed']
        else {'activity': 'com.ss.android.ugc.aweme.DYLoginActivity', 'overlay': None, 'ui_available': True}
    )

    assert nav.dismiss_login_prompt(time.monotonic() + 15, lambda: False) is True
    assert adb_cmds == [('shell', 'input', 'keyevent', '4')] * 2
    assert taps == [('100', '140')]


def test_wait_live_page_login_falls_back_to_whitelist_after_two_backs():
    """进房等待期遇不响应 BACK 的登录页时，2 次 BACK 后改用白名单点纯图标关闭。"""
    import time
    from types import SimpleNamespace

    login_xml = (
        '<hierarchy><node bounds="[0,0][1080,1920]">'
        '<node text="一键登录" bounds="[180,900][900,1040]" clickable="true" />'
        '<node content-desc="关闭" bounds="[920,100][1000,180]" clickable="true" />'
        '</node></hierarchy>'
    )
    state = {'cleared': False}
    backs = []
    taps = []

    def run_adb(*args, **kwargs):
        if args[:3] == ('shell', 'input', 'tap'):
            taps.append(args[3:])
            state['cleared'] = True
        out = login_xml if args[:2] == ('shell', 'cat') else ''
        return SimpleNamespace(exit_code=0, stdout=out, stderr='')

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.adb_client = SimpleNamespace(run_adb=run_adb)
    nav._invalidate_focus_cache = lambda: None
    nav._navigation_sleep = lambda *a: True
    nav._adb = lambda *args, **kw: backs.append(args) or ''
    nav.get_current_focus_activity = lambda: (
        'com.ss.android.ugc.aweme.live.LivePlayActivity'
        if state['cleared']
        else 'com.ss.android.ugc.aweme.DYLoginActivity'
    )

    assert nav.wait_live_page(time.monotonic() + 15, lambda: False) is True
    assert backs == [('shell', 'input', 'keyevent', '4')] * 2
    assert taps == [('960', '140')]


def test_dismiss_embedded_popup_only_taps_whitelisted_card_and_never_sends_back():
    """录中内嵌弹窗探测仅在直播页命中白名单时安全点击，未命中或离场零点击、绝不按 BACK。"""
    import time
    from types import SimpleNamespace

    friends_xml = (
        '<hierarchy><node bounds="[0,0][1080,1920]">'
        '<node text="发现抖音朋友" bounds="[200,700][880,780]" />'
        '<node text="拒绝" bounds="[180,1300][480,1440]" clickable="true" />'
        '<node text="继续" bounds="[600,1300][900,1440]" clickable="true" />'
        '</node></hierarchy>'
    )
    taps = []
    backs = []
    current_xml = [friends_xml]

    def run_adb(*args, **kwargs):
        if args[:3] == ('shell', 'input', 'tap'):
            taps.append(args[3:])
        out = current_xml[0] if args[:2] == ('shell', 'cat') else ''
        return SimpleNamespace(exit_code=0, stdout=out, stderr='')

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.adb_client = SimpleNamespace(run_adb=run_adb)
    nav._invalidate_focus_cache = lambda: None
    nav._adb = lambda *args, **kw: backs.append(args) or ''
    nav.inspect_live_surface = lambda **kw: {
        'activity': 'com.ss.android.ugc.aweme.live.LivePlayActivity', 'overlay': None, 'ui_available': True
    }

    assert nav.dismiss_embedded_popup(time.monotonic() + 8, lambda: False) is True
    assert taps == [('330', '1370')]
    assert backs == []

    # 非白名单白底歌单页：零点击、零 BACK
    taps.clear()
    current_xml[0] = (
        '<hierarchy><node bounds="[0,0][1080,1920]">'
        '<node text="今日歌单：晴天" bounds="[200,600][880,1200]" />'
        '<node content-desc="关闭" bounds="[920,100][1000,180]" clickable="true" />'
        '</node></hierarchy>'
    )
    assert nav.dismiss_embedded_popup(time.monotonic() + 8, lambda: False) is False
    assert taps == [] and backs == []

    # 不在直播页时直接跳过，不导出控件树
    dump_called = []
    nav.adb_client = SimpleNamespace(run_adb=lambda *a, **kw: dump_called.append(a) or SimpleNamespace(exit_code=0, stdout='', stderr=''))
    nav.inspect_live_surface = lambda **kw: {
        'activity': 'com.ss.android.ugc.aweme.main.MainActivity', 'overlay': None, 'ui_available': True
    }
    assert nav.dismiss_embedded_popup(time.monotonic() + 8, lambda: False) is False
    assert dump_called == []

