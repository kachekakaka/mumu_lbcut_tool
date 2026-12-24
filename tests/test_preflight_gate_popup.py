"""测试开录门禁原因分流与白名单弹窗穿透 (Ticket 08)。"""
from unittest.mock import MagicMock, patch
import pytest

from src.worker.controller import (
    WorkerController,
    WorkerConfig,
    EXIT_TARGET_INVALID,
)


def test_preflight_gate_unresolved_short_link_rejected(capsys):
    """检测到未清洗的短链时，Worker 严格拒绝执行并返回 EXIT_TARGET_INVALID (2)。"""
    config = WorkerConfig(
        vmindex=0,
        target="https://v.douyin.com/iANgXXXX/",
        allow_unconfirmed_identity=True,  # 本用例验证输入清洗；双标识配置校验另测。
        output_dir=MagicMock(),
    )
    controller = WorkerController(config=config)
    code = controller.run()
    assert code == EXIT_TARGET_INVALID
    captured = capsys.readouterr()
    assert "目标非法阻断" in captured.err or "需由上层调度平台解析" in captured.err


def test_popup_bypass_handles_youth_mode_dialog():
    """遇到青少年模式等白名单弹窗时，穿透器识别并点击关闭/我知道了。"""
    from src.worker.popup_bypasser import PopupBypasser

    mock_adb = MagicMock()
    # 模拟 UI dump 包含青少年模式
    ui_dump_with_youth_mode = """
    <hierarchy><node text="为呵护未成年人健康成长，抖音特别推出青少年模式" bounds="[100,500][900,1000]">
        <node text="我知道了" resource-id="com.ss.android.ugc.aweme:id/confirm_btn" bounds="[200,1100][800,1200]" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=ui_dump_with_youth_mode, stderr="")

    bypasser = PopupBypasser(adb_client=mock_adb)
    handled = bypasser.detect_and_dismiss_popups()
    assert handled is True
    # 验证向坐标发起了 tap
    mock_adb.run_adb.assert_any_call("shell", "input", "tap", "500", "1150", timeout=pytest.approx(3.0, 1.0))


def test_popup_bypass_taps_agree_not_disagree_on_first_launch_privacy_dialog():
    """抖音首次启动的个人信息保护指引：“不同意”排在“同意”之前，必须点“同意”。"""
    from src.worker.popup_bypasser import PopupBypasser

    mock_adb = MagicMock()
    privacy = """
    <hierarchy><node text="" bounds="[0,0][1080,1920]">
        <node text="个人信息保护指引" bounds="[180,560][900,620]" />
        <node text="欢迎使用抖音！我们将通过《用户服务协议》与《基础服务数据处理规则》帮助你了解" bounds="[180,640][900,1300]" />
        <node text="不同意" bounds="[440,1340][640,1400]" />
        <node text="同意" bounds="[120,1420][960,1520]" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=privacy, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups() is True
    taps = [c for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert [c.args[3:] for c in taps] == [("540", "1470")]


def test_popup_bypass_denies_android_notification_permission_dialog():
    """抖音首次启动后的系统通知权限框：录制不需要通知，点“不允许”，不能误点“允许”。"""
    from src.worker.popup_bypasser import PopupBypasser

    mock_adb = MagicMock()
    dialog = """
    <hierarchy><node text="" package="com.android.permissioncontroller" bounds="[0,0][1080,1920]">
        <node text="要允许“抖音”向您发送通知吗？" package="com.android.permissioncontroller" bounds="[147,762][933,936]" />
        <node text="允许" package="com.android.permissioncontroller" bounds="[147,1014][933,1182]" />
        <node text="不允许" package="com.android.permissioncontroller" bounds="[147,1194][933,1362]" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=dialog, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups() is True
    taps = [c for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert [c.args[3:] for c in taps] == [("540", "1278")]


def test_popup_bypass_matches_content_desc_icon_with_arbitrary_attribute_order():
    """纯图标关闭按钮仅带 content-desc 且属性顺序不固定时，也能准确点击关闭图标。"""
    from src.worker.popup_bypasser import PopupBypasser

    mock_adb = MagicMock()
    dialog = """
    <hierarchy><node bounds="[0,0][1080,1920]" text="">
        <node bounds="[120,620][960,700]" text="登录后，优化你的直播推荐体验" />
        <node bounds="[920,630][1000,710]" content-desc="关闭" text="" clickable="true" />
        <node bounds="[160,1200][920,1320]" text="一键登录" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=dialog, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups() is True
    taps = [c for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert [c.args[3:] for c in taps] == [("960", "670")]


@pytest.mark.parametrize("prompt,allow_text,deny_text", [
    ("要允许“抖音”获取此设备的位置信息吗？", "仅在使用此应用时允许", "不允许"),
    ("要允许“抖音”访问此设备上的照片和媒体吗？", "允许", "拒绝"),
    ("要允许“抖音”拨打和管理电话吗？", "允许", "禁止"),
])
def test_popup_bypass_denies_system_permission_dialogs(prompt, allow_text, deny_text):
    """定位、存储和电话等系统权限框统一安全拒绝，绝不误点允许。"""
    from src.worker.popup_bypasser import PopupBypasser

    mock_adb = MagicMock()
    dialog = f"""
    <hierarchy><node package="com.android.permissioncontroller" bounds="[0,0][1080,1920]">
        <node text="{prompt}" bounds="[120,700][960,860]" />
        <node text="{allow_text}" bounds="[120,900][960,1040]" clickable="true" />
        <node text="{deny_text}" bounds="[120,1080][960,1220]" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=dialog, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups() is True
    taps = [c for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert [c.args[3:] for c in taps] == [("540", "1150")]


def test_popup_bypass_dismisses_find_friends_and_login_guide_without_tapping_continue():
    """居中发现抖音朋友点拒绝、全屏登录引导点跳过，绝不点继续或一键登录。"""
    from src.worker.popup_bypasser import (
        PopupBypasser,
        EMBEDDED_POPUP_PATTERNS,
        LOGIN_DISMISS_PATTERNS,
    )

    mock_adb = MagicMock()
    friends_xml = """
    <hierarchy><node bounds="[0,0][1080,1920]">
        <node text="发现抖音朋友" bounds="[200,700][880,780]" />
        <node text="登录后才能找到朋友" bounds="[200,800][880,900]" />
        <node bounds="[180,1300][480,1440]" clickable="true">
            <node text="拒绝" bounds="[280,1340][380,1400]" clickable="false" />
        </node>
        <node text="继续" bounds="[600,1300][900,1440]" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=friends_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is True
    taps = [c for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert [c.args[3:] for c in taps] == [("330", "1370")]

    mock_adb.reset_mock()
    login_xml = """
    <hierarchy><node bounds="[0,0][1080,1920]">
        <node text="登录后体验完整功能" bounds="[180,300][900,400]" />
        <node text="一键登录" bounds="[180,900][900,1040]" clickable="true" />
        <node text="跳过" bounds="[40,100][160,180]" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=login_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=LOGIN_DISMISS_PATTERNS) is True
    taps = [c for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert [c.args[3:] for c in taps] == [("100", "140")]


def test_popup_bypass_ignores_unrelated_live_room_close_icon_and_privacy_in_embedded_subset():
    """未命中弹窗语境的普通页面绝不误点关闭按钮；录中内嵌子集不触发首次启动协议规则。"""
    from src.worker.popup_bypasser import PopupBypasser, EMBEDDED_POPUP_PATTERNS

    mock_adb = MagicMock()
    live_xml = """
    <hierarchy><node bounds="[0,0][1080,1920]">
        <node text="今日歌单：晴天 / 七里香" bounds="[160,500][920,1200]" />
        <node content-desc="关闭" bounds="[960,80][1040,160]" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=live_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is False
    assert not any(c.args[:3] == ("shell", "input", "tap") for c in mock_adb.run_adb.call_args_list)

    mock_adb.reset_mock()
    privacy_xml = """
    <hierarchy><node bounds="[0,0][1080,1920]">
        <node text="个人信息保护指引《服务协议》" bounds="[120,600][960,900]" />
        <node text="同意" bounds="[120,1400][960,1500]" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=privacy_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is False
    assert not any(c.args[:3] == ("shell", "input", "tap") for c in mock_adb.run_adb.call_args_list)

    # 歌单卡片含“更新”字样时绝不误点直播间右上角“关闭”图标
    mock_adb.reset_mock()
    song_update_xml = """
    <hierarchy><node bounds="[0,0][1080,1920]">
        <node text="今日歌单更新：周杰伦专场" bounds="[160,500][920,1200]" />
        <node content-desc="关闭" bounds="[960,80][1040,160]" clickable="true" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=song_update_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is False
    assert not any(c.args[:3] == ("shell", "input", "tap") for c in mock_adb.run_adb.call_args_list)


def test_popup_bypass_returns_false_on_budget_exhausted_or_tap_failure():
    """控件树超时、点击阶段预算耗尽或 ADB 点击返回非零退出码时均安全返回 False，不抛异常。"""
    import time
    from src.worker.popup_bypasser import PopupBypasser, EMBEDDED_POPUP_PATTERNS

    friends_xml = """
    <hierarchy><node bounds="[0,0][1080,1920]">
        <node text="发现抖音朋友" bounds="[200,700][880,780]" />
        <node text="拒绝" bounds="[180,1300][480,1440]" clickable="true" />
    </node></hierarchy>
    """
    # 1) 点击返回非零退出码 -> False
    mock_adb = MagicMock()
    def fail_tap(*args, **kwargs):
        if args[:3] == ("shell", "input", "tap"):
            return MagicMock(exit_code=1, stdout="", stderr="tap failed")
        return MagicMock(exit_code=0, stdout=friends_xml, stderr="")
    mock_adb.run_adb.side_effect = fail_tap
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is False

    # 2) 点击前预算耗尽 -> 捕获 TimeoutError 并返回 False
    bypasser = PopupBypasser(adb_client=mock_adb)
    bypasser.get_ui_dump = lambda: friends_xml
    bypasser.deadline = time.monotonic() + 0.2
    assert bypasser.detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is False

    # 3) UIAutomator 导出超时 -> 返回 False 且零点击
    mock_adb2 = MagicMock()
    mock_adb2.run_adb.side_effect = TimeoutError("uiautomator timeout")
    assert PopupBypasser(adb_client=mock_adb2).detect_and_dismiss_popups(patterns=EMBEDDED_POPUP_PATTERNS) is False


def test_popup_bypass_matches_android15_douyin_login_accessibility_close_button():
    """真机 Android 15 抖音 DYLoginActivity 顶部关闭图标带无障碍后缀“关闭，按钮”时准确点击，不误点其他按钮。"""
    from src.worker.popup_bypasser import PopupBypasser, LOGIN_DISMISS_PATTERNS

    real_login_xml = """
    <hierarchy rotation="0"><node bounds="[0,0][900,1600]">
        <node text="" content-desc="关闭，按钮" clickable="true" bounds="[12,48][100,136]" />
        <node text="帮助" content-desc="帮助, 按钮" clickable="true" bounds="[808,48][868,136]" />
        <node text="登录发现更多精彩" content-desc="" clickable="false" bounds="[48,200][820,259]" />
        <node text="密码登录" content-desc="密码登录，按钮" clickable="true" bounds="[48,474][186,513]" />
        <node text="验证并登录" content-desc="" clickable="true" bounds="[48,561][852,661]" />
    </node></hierarchy>
    """
    mock_adb = MagicMock()
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=real_login_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=LOGIN_DISMISS_PATTERNS) is True
    taps = [c.args for c in mock_adb.run_adb.call_args_list if c.args[:3] == ("shell", "input", "tap")]
    assert taps == [("shell", "input", "tap", "56", "92")]

    # 仅有复合否定词“不再关闭，按钮”时即使去掉“，按钮”仍不得命中 fullmatch
    mock_adb.reset_mock()
    non_match_xml = """
    <hierarchy rotation="0"><node bounds="[0,0][900,1600]">
        <node text="登录发现更多精彩" content-desc="" bounds="[48,200][820,259]" />
        <node text="" content-desc="不再关闭，按钮" clickable="true" bounds="[12,48][100,136]" />
        <node text="" content-desc="按钮" clickable="true" bounds="[200,48][280,136]" />
    </node></hierarchy>
    """
    mock_adb.run_adb.return_value = MagicMock(exit_code=0, stdout=non_match_xml, stderr="")
    assert PopupBypasser(adb_client=mock_adb).detect_and_dismiss_popups(patterns=LOGIN_DISMISS_PATTERNS) is False
    assert not any(c.args[:3] == ("shell", "input", "tap") for c in mock_adb.run_adb.call_args_list)
