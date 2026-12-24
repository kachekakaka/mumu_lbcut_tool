"""抖音直播间 Intent 导航与原地刷新控制器。"""
from pathlib import Path
from dataclasses import replace
import logging
import subprocess
import time
import threading
import re
import xml.etree.ElementTree as ET

from src.mvp.command import run_client
from src.mvp.config import get_adb_exe
from src.worker.adb_client import AdbDeviceClient
from src.worker.live_overlay import (LIVE_ACTIVITY, VIDEO_SURFACE_MARKER, classify_live_surface,
                                     parse_focus, parse_live_video_surface)
from src.worker.room_locator import (RoomEvidence, activity_records, fresh_profile_evidence, focused_room_evidence,
                                      current_live_fragment_evidence)

logger = logging.getLogger(__name__)

DOUYIN_PACKAGE = "com.ss.android.ugc.aweme"
LIVE_COMPONENT = DOUYIN_PACKAGE + "/.live.LivePlayActivity"
IDENTITY_SPLIT_1 = "__MUMU_ID_SPLIT_1__"
IDENTITY_SPLIT_2 = "__MUMU_ID_SPLIT_2__"
SURFACE_VIDEO_SPLIT = "__MUMU_SF_SPLIT__"
STALL_DIAG_SPLIT = "__MUMU_DIAG_SPLIT__"
STALL_DIAG_AUDIO_MAX_CHARS = 1000
STALL_DIAG_LOGCAT_MAX_CHARS = 2400
FAST_IDENTITY_TRIES = 6
FAST_IDENTITY_INTERVAL_SEC = 1.0

def _focus_summary(focus):
    if focus is None:
        return "focus=none"
    return f"component={focus.component} title={focus.title} owns_window={focus.owns_component_window}"


class WorkerNavigator:
    """负责通过 ADB 执行抖音直播间的秒级唤起、原地自愈刷新及权限放行。"""

    def __init__(self, serial: str, adb_exe: Path | None = None):
        self.serial = serial
        adb = adb_exe or get_adb_exe()
        if not adb or not Path(adb).exists():
            raise FileNotFoundError(f"未找到 adb.exe: {adb}")
        self.adb_exe = Path(adb).resolve()
        self.adb_client = AdbDeviceClient(serial=self.serial, adb_exe=self.adb_exe)
        self.target_kind = "auto"
        self.target_web_rid = None
        self.last_gate_reason = "render_timeout"
        self._operation_deadline = None
        self._last_adb_failed = False
        self._navigation_generation = 0
        self._profile_entry_clicked_generation = None
        self._probe_metrics = {}
        self._probe_metrics_lock = threading.Lock()
        self.capture_generation = 0
        self._focus_snapshot_cache = None
        self._focus_revision = 0

    def _invalidate_focus_cache(self) -> None:
        self._focus_snapshot_cache = None
        self._focus_revision = getattr(self, '_focus_revision', 0) + 1

    def begin_capture(self, generation):
        self.capture_generation = generation
        self._invalidate_focus_cache()

    def device_online(self) -> bool:
        if self.adb_client.is_device_ready(timeout=3.0):
            return True
        self._invalidate_focus_cache()
        return self.adb_client.ensure_connected(timeout=5.0)

    def _adb(self, *args: str, timeout: float = 5.0) -> str:
        """执行 ADB 命令，遇到断连自动有界重试。"""
        if args[:2] == ("shell", "input") or (args[:2] == ("shell", "am") and "start" in args):
            self._invalidate_focus_cache()
        try:
            self._last_adb_failed = False
            if self._operation_deadline is not None:
                timeout = min(timeout, self._operation_deadline - time.monotonic())
                if timeout < 1.0:
                    raise TimeoutError("导航流程预算耗尽")
            reclaim = .2 if self._operation_deadline is not None else 0
            options = ({'observer': threading.current_thread().name,
                        'generation': getattr(self, 'capture_generation', 0)}
                       if args[:3] == ('shell','dumpsys','input') else {})
            res = self.adb_client.run_adb(*args, timeout=timeout-reclaim, **options)
            self._last_adb_failed = res.exit_code != 0
            output = res.stdout.strip() or res.stderr.strip()
            if "not found" in output or "offline" in output:
                remaining = (self._operation_deadline - time.monotonic()) if self._operation_deadline is not None else 8.0
                if remaining < 4.0:
                    return ''
                self._invalidate_focus_cache()
                self.adb_client.ensure_connected(timeout=min(3.0, remaining-2.0))
                retry_budget = min(timeout, self._operation_deadline-time.monotonic()) if self._operation_deadline is not None else timeout
                if retry_budget < 1.0:
                    return ''
                res2 = self.adb_client.run_adb(*args, timeout=retry_budget-reclaim, **options)
                self._last_adb_failed = res2.exit_code != 0
                output = res2.stdout.strip()
            return output
        except Exception as e:
            self._last_adb_failed = True
            logger.warning(f"执行 ADB 指令失败: {args}, 错误: {e}")
            return ""

    def get_current_focus_snapshot(self) -> tuple[str | None, str | None]:
        """一次读取同时提供 package/activity；短时复用，UI 操作会主动失效。"""
        now = time.monotonic()
        cached = getattr(self, "_focus_snapshot_cache", None)
        if cached is not None and now - cached[0] <= 0.25:
            return cached[1], cached[2]

        revision = getattr(self, '_focus_revision', 0)
        focus = parse_focus(self._adb("shell", "dumpsys", "input"))
        if not focus or not focus.owns_component_window or revision != getattr(self, '_focus_revision', 0):
            return None, None
        package, activity = focus.component.split('/', 1)[0], focus.activity
        self._focus_snapshot_cache = (time.monotonic(), package, activity)
        return package, activity

    def get_current_focus_package(self) -> str | None:
        """获取当前前台聚焦的应用包名。"""
        return self.get_current_focus_snapshot()[0]

    def get_current_focus_activity(self) -> str | None:
        """获取当前前台聚焦的完整 Activity 类名。"""
        return self.get_current_focus_snapshot()[1]

    def configure_target(self, kind: str = "auto", web_rid: str | None = None):
        """保留目标种类；同一任务首次进入和自愈使用完全相同的路由。"""
        if kind not in {"auto", "room_id", "web_rid"}:
            raise ValueError("未知 target_kind")
        self.target_kind = kind
        self.target_web_rid = web_rid

    def _send_room_intent(self, room_id: str, web_rid: str | None = None) -> bool:
        internal = self.target_kind == "room_id" or (
            self.target_kind == "auto" and re.fullmatch(r"\d{19}", str(room_id)) is not None)
        fallback = web_rid or self.target_web_rid
        if internal:
            uri = f"snssdk1128://live?room_id={room_id}"
            out = self._adb("shell", "am", "start", "-a", "android.intent.action.VIEW", "-d", uri,
                            "-p", DOUYIN_PACKAGE)
            if out and "Error" not in out and not self._last_adb_failed:
                return True
            if not fallback:
                return False
        target = fallback or room_id
        uri = str(target) if str(target).startswith(("http://", "https://")) else f"https://live.douyin.com/{target}"
        out = self._adb("shell", "am", "start", "-a", "android.intent.action.VIEW", "-d", uri,
                        "-p", DOUYIN_PACKAGE)
        return bool(out) and "Error" not in out and not self._last_adb_failed

    def _record_probe_timing(self, name: str, elapsed_ms: float, status: str) -> None:
        lock = getattr(self, "_probe_metrics_lock", None)
        if lock is None:
            self._probe_metrics_lock = threading.Lock()
            lock = self._probe_metrics_lock
        with lock:
            if not hasattr(self, "_probe_metrics"):
                self._probe_metrics = {}
            row = self._probe_metrics.setdefault(name, {
                "count": 0, "total_ms": 0.0, "max_ms": 0.0, "failures": 0,
            })
            row["count"] += 1
            row["total_ms"] += elapsed_ms
            row["max_ms"] = max(row["max_ms"], elapsed_ms)
            row["failures"] += int(status != "ok")

    def reset_metrics(self) -> None:
        lock = getattr(self, "_probe_metrics_lock", None)
        if lock is None:
            self._probe_metrics_lock = threading.Lock()
            lock = self._probe_metrics_lock
        with lock:
            self._probe_metrics = {}
        self.adb_client.reset_metrics()

    def metrics_snapshot(self) -> dict:
        lock = getattr(self, "_probe_metrics_lock", None)
        if lock is None:
            self._probe_metrics_lock = threading.Lock()
            lock = self._probe_metrics_lock
        with lock:
            probes = {
                name: {**row, "total_ms": round(row["total_ms"], 1),
                       "max_ms": round(row["max_ms"], 1)}
                for name, row in self._probe_metrics.items()
            }
        return {"adb": self.adb_client.metrics_snapshot(), "probes": probes}

    def capture_subject_sample(self):
        from PIL import Image
        import numpy as np
        frame = self._capture_frame_array()
        if frame is None:
            return None
        image = Image.fromarray(frame).convert("L").resize((160, 288))
        return np.asarray(image, dtype=np.float32)[43:187, 8:152]

    def _capture_frame_array(self):
        """通过 ADB 直接从内存截帧解码为 RGB 图像矩阵，并记录耗时；连环超时触发短熔断防恢复期拖死。"""
        now_mono = time.monotonic()
        cooldown_until = getattr(self, "_screencap_cooldown_until", 0.0)
        if cooldown_until > now_mono:
            return None
        started = now_mono
        status = "error"
        try:
            import io
            import numpy as np
            from PIL import Image
            cmd = [str(self.adb_exe), "-s", self.serial, "exec-out", "screencap", "-p"]
            budget = 6.0
            if self._operation_deadline is not None:
                budget = min(budget, self._operation_deadline - time.monotonic())
                if budget < 1.0:
                    return None
            res = run_client(cmd, timeout=budget, cwd=self.adb_exe.parent, binary=True)
            if res.returncode == 0 and len(res.stdout) > 0:
                img = Image.open(io.BytesIO(res.stdout)).convert("RGB")
                status = "ok"
                self._screencap_timeout_streak = 0
                self._screencap_cooldown_until = 0.0
                return np.array(img)
        except (TimeoutError, subprocess.TimeoutExpired) as e:
            status = "timeout"
            streak = getattr(self, "_screencap_timeout_streak", 0) + 1
            self._screencap_timeout_streak = streak
            if streak >= 2:
                self._screencap_cooldown_until = time.monotonic() + 20.0
                logger.warning("screencap 连续 %d 次超时，启动 20s 短熔断避免恢复期卡死: %s", streak, e)
            else:
                logger.warning(f"内存截帧解码异常: {e}")
        except Exception as e:
            logger.warning(f"内存截帧解码异常: {e}")
        finally:
            self._record_probe_timing("screenshot", (time.monotonic()-started)*1000.0, status)
        return None

    def detect_current_room_identity(self) -> tuple[str | None, str | None]:
        """只读取主播 UID 证据；展示短号、场次 room_id 绝不冒充 UID。"""
        try:
            from src.worker.popup_bypasser import PopupBypasser
            text = PopupBypasser(self.adb_client).get_ui_dump()
            begin = text.find("<hierarchy")
            if begin < 0:
                return None, None
            end = text.rfind("</hierarchy>")
            tree = ET.fromstring(text[begin:end + len("</hierarchy>")])
            uids, nickname = set(), None
            for node in tree.iter("node"):
                key = node.get("resource-id", "").rsplit("/", 1)[-1]
                value = node.get("text", "").strip()
                if key in {"author_uid", "author_id", "user_id"} and re.fullmatch(r"\d+", value):
                    uids.add(value)
                if key in {"user_name", "author_name"} and value:
                    nickname = value
            return (next(iter(uids)) if len(uids) == 1 else None), nickname
        except Exception as exc:
            logger.warning("当前主播身份无法可靠读取: %s", exc)
            return None, None

    def _navigation_sleep(self, seconds, deadline, stop_requested):
        end = min(deadline, time.monotonic() + seconds)
        while time.monotonic() < end:
            if stop_requested():
                return False
            time.sleep(max(0.0, min(.1, end-time.monotonic())))
        return not stop_requested()

    def navigate_route(self, target, web_rid, route, deadline, stop_requested):
        """根据页面反馈选择入口，不把系统已受理当作定位完成。"""
        self._navigation_generation = getattr(self, "_navigation_generation", 0) + 1
        self._profile_entry_clicked_generation = None
        self._invalidate_focus_cache()
        old = self._operation_deadline
        self._operation_deadline = deadline
        try:
            if stop_requested():
                return False
            for _ in range(3):
                act = self.get_current_focus_activity() or ''
                if 'UserProfileActivity' in act or 'login' in act.lower():
                    self._adb('shell', 'input', 'keyevent', '4')
                    if not self._navigation_sleep(.3, deadline, stop_requested):
                        return False
                else:
                    break
            if route == 'reset' or self.get_current_focus_package() != DOUYIN_PACKAGE:
                self._adb('shell', 'am', 'start', '-n', f'{DOUYIN_PACKAGE}/.main.MainActivity')
                if not self._navigation_sleep(2.5, deadline, stop_requested):
                    return False
            if route == 'web':
                uri = str(web_rid) if str(web_rid).startswith('https://') else f'https://live.douyin.com/{web_rid}'
                output = self._adb('shell', 'am', 'start', '-a', 'android.intent.action.VIEW',
                                   '-d', uri, '-p', DOUYIN_PACKAGE)
                ok = bool(output) and 'Error' not in output and not self._last_adb_failed
            else:
                ok = self._send_room_intent(target, web_rid)
            if ok:
                self._navigation_sleep(1.0, deadline, stop_requested)
            return ok and not stop_requested()
        finally:
            self._operation_deadline = old

    def _dismiss_whitelisted_popup(self, deadline, *, patterns=None, dump_timeout_sec=4.0) -> bool:
        """统一执行白名单控件树点击并在命中后失效焦点缓存，预算耗尽时安全返回 False。"""
        from src.worker.popup_bypasser import PopupBypasser
        remaining = deadline - time.monotonic()
        if remaining < 1.0:
            return False
        bypasser = PopupBypasser(self.adb_client)
        bypasser.dump_timeout_sec = min(dump_timeout_sec, max(1.0, remaining - 1.5))
        bypasser.deadline = min(deadline, time.monotonic() + max(dump_timeout_sec + 2.5, 6.0))
        if bypasser.detect_and_dismiss_popups(patterns=patterns):
            self._invalidate_focus_cache()
            return True
        return False

    def wait_live_page(self, deadline, stop_requested):
        from src.worker.popup_bypasser import LOGIN_DISMISS_PATTERNS
        old = self._operation_deadline
        self._operation_deadline = deadline
        main_seen_since = None
        next_home_popup_check = 0.0
        login_backs = 0
        login_popup_tried = False

        try:
            while time.monotonic() < deadline and not stop_requested():
                act = self.get_current_focus_activity() or ''
                if 'LivePlayActivity' in act:
                    self.last_gate_reason = ''
                    return True
                if 'login' in act.lower():
                    main_seen_since = None
                    self.last_gate_reason = 'login_blocked'
                    if login_backs < 2:
                        self._adb('shell', 'input', 'keyevent', '4')
                        login_backs += 1
                    elif not login_popup_tried:
                        login_popup_tried = True
                        if self._dismiss_whitelisted_popup(
                            min(deadline, time.monotonic() + 5.0),
                            patterns=LOGIN_DISMISS_PATTERNS,
                            dump_timeout_sec=3.0,
                        ):
                            login_backs = 0
                            login_popup_tried = False
                            continue
                elif 'MainActivity' in act:
                    login_backs = 0
                    login_popup_tried = False
                    if main_seen_since is None:
                        main_seen_since = time.monotonic()
                    self.last_gate_reason = 'navigation_failed'
                    # 首次启动的协议框、青少年模式等白名单弹窗叠在首页上，会吞掉直播 Intent。
                    if time.monotonic() >= next_home_popup_check:
                        next_home_popup_check = time.monotonic() + 3
                        if self._dismiss_whitelisted_popup(
                            min(deadline, time.monotonic() + 5.0),
                            dump_timeout_sec=3.0,
                        ):
                            main_seen_since = None
                            continue
                    if time.monotonic()-main_seen_since >= 10:
                        return False
                elif not act:
                    main_seen_since = None
                    self.last_gate_reason = 'page_probe_unavailable'
                else:
                    login_backs = 0
                    login_popup_tried = False
                    self._dismiss_whitelisted_popup(
                        min(deadline, time.monotonic() + 5.0),
                        dump_timeout_sec=3.0,
                    )
                self._navigation_sleep(.5, deadline, stop_requested)
            return False
        finally:
            self._operation_deadline = old

    @staticmethod
    def _anchor_entry_point(tree, width, height):
        """优先定位直播顶部真实头像容器，不点昵称文字或关注按钮。"""
        parent = {child: node for node in tree.iter() for child in node}
        choices = []
        for node in tree.iter('node'):
            key = node.get('resource-id','').rsplit('/',1)[-1]
            if node.get('package') != DOUYIN_PACKAGE or key not in {'avatar_container','user_avatar','author_avatar'}:
                continue
            match = re.fullmatch(r'\[(\d+),(\d+)\]\[(\d+),(\d+)\]',node.get('bounds',''))
            if not match:
                continue
            x1,y1,x2,y2 = map(int,match.groups())
            if 0 <= x1 < x2 < width*.25 and height*.03 <= y1 < y2 < height*.18:
                choices.append(((x1+x2)//2,(y1+y2)//2))
        unique = list(dict.fromkeys(choices))
        if len(unique)==1:
            return unique[0]

        # 某些版本只把头像节点作为不可点击子项暴露；只有唯一头像且父容器可点击才接受。
        fallback=[]
        for node in tree.iter('node'):
            key=node.get('resource-id','').rsplit('/',1)[-1]
            if node.get('package') != DOUYIN_PACKAGE or key not in {'user_name','author_name'}:
                continue
            ancestor=parent.get(node)
            while ancestor is not None:
                if ancestor.tag=='node' and ancestor.get('package')==DOUYIN_PACKAGE and ancestor.get('clickable')=='true':
                    match=re.fullmatch(r'\[(\d+),(\d+)\]\[(\d+),(\d+)\]',ancestor.get('bounds',''))
                    if match:
                        x1,y1,x2,y2=map(int,match.groups())
                        if 0 <= x1 < x2 < width*.65 and height*.03 <= y1 < y2 < height*.18:
                            fallback.append(((x1+x2)//2,(y1+y2)//2))
                    break
                ancestor=parent.get(ancestor)
        fallback=list(dict.fromkeys(fallback))
        return fallback[0] if len(fallback)==1 else None

    @staticmethod
    def _profile_sheet_avatar_point(frame):
        """在已打开的主播资料半屏卡片中定位头像；仅支持已验证的竖屏浅色卡片。

        Android 15 的直播动效可能令 UIAutomator 第二次 dump 报
        'could not get idle state'。此时用截图确认底部浅色资料卡存在，
        再点击已实测的头像相对位置；未检测到卡片时绝不盲点。
        """
        if frame is None:
            return None
        import numpy as np
        h, w = frame.shape[:2]
        if not 1.6 < h / w < 2.3:
            return None

        def patch_luma(rx, ry, radius=10):
            x, y = int(w * rx), int(h * ry)
            patch = frame[max(0, y-radius):min(h, y+radius),
                          max(0, x-radius):min(w, x+radius), :3]
            return float(np.mean(patch)) if patch.size else 0.0

        # 资料卡以底部白色/浅色 sheet 覆盖直播画面；两处独立采样降低误判。
        live_bg = patch_luma(.95, .20)
        sheet_right_top = patch_luma(.95, .50)
        sheet_right_mid = patch_luma(.95, .70)
        avatar_area = patch_luma(.14, .335)
        if live_bg > 150 or sheet_right_top < 225 or sheet_right_mid < 220:
            return None
        if avatar_area > 248 or avatar_area < 25:
            return None
        return int(w * .14), int(h * .335)

    def observe_live_room(self, deadline, stop_requested):
        self._observation_returned_to_live = True
        evidence = self._observe_live_room(deadline, stop_requested)
        return replace(evidence, returned_to_live=self._observation_returned_to_live)

    def _observe_live_room(self, deadline, stop_requested):
        """优先从当前 LivePlayFragment 直接读取场次 UID/room_id，失败才走资料页回退。

        快速路径只读取当前 LivePlayActivity 的 Fragment mArguments，不查询公网，
        不读取账号凭证，不点击任何 UI。证据缺失或冲突时才使用原有资料卡取证。
        """
        from src.worker.popup_bypasser import PopupBypasser
        old = self._operation_deadline
        self._operation_deadline = deadline
        operation_deadline = deadline - min(10.0, max(2.0, (deadline-time.monotonic())*.2))
        self._operation_deadline = operation_deadline
        card_open = False
        profile_open = False
        fast_identity = False
        live_task = None
        frame = None
        try:
            if stop_requested():
                return RoomEvidence(source='cancelled')
            current_activity = self.get_current_focus_activity() or ''
            if 'LivePlayActivity' not in current_activity:
                return RoomEvidence(source='login_blocked' if 'login' in current_activity.lower() else 'page_changed' if current_activity else 'page_probe_unavailable')
            # 先读取当前 Activity 顶部 Fragment 参数；成功时完全跳过 UIAutomator 和头像点击。
            # 直播页刚打开时参数可能尚未就绪，先短暂重读，避免过早落入耗时且需点击的资料卡取证。
            for fast_try in range(FAST_IDENTITY_TRIES):
                if getattr(self, '_profile_entry_clicked_generation', None) == getattr(self, '_navigation_generation', 0):
                    break  # 已点击的资料卡先处理完，不用其背后的 Fragment 跳过返回确认。
                if stop_requested() or time.monotonic() >= operation_deadline:
                    return RoomEvidence(source='observation_budget_exhausted')
                activity_top = self._adb('shell', 'dumpsys', 'activity', LIVE_COMPONENT,
                                         timeout=min(8.0, max(1.0, operation_deadline-time.monotonic())))
                fast_evidence = current_live_fragment_evidence(activity_top, current_activity)
                if fast_evidence is not None:
                    fast_identity = True
                    logger.info('从当前 LivePlayFragment 取得身份：room_id=%s uid=%s（第 %d 次读取）',
                                fast_evidence.room_id, fast_evidence.anchor_uid, fast_try+1)
                    return fast_evidence
                if fast_try+1 < FAST_IDENTITY_TRIES:
                    if operation_deadline-time.monotonic() < FAST_IDENTITY_INTERVAL_SEC+15:
                        break
                    if not self._navigation_sleep(FAST_IDENTITY_INTERVAL_SEC, operation_deadline, stop_requested):
                        return RoomEvidence(source='cancelled')
                    current_activity = self.get_current_focus_activity() or ''
                    if 'LivePlayActivity' not in current_activity:
                        return RoomEvidence(source='login_blocked' if 'login' in current_activity.lower() else 'page_changed' if current_activity else 'page_probe_unavailable')
            self._observation_returned_to_live = False
            frame = self._capture_frame_array()
            if frame is None:
                return RoomEvidence(source='screenshot_unavailable')
            h, w = frame.shape[:2]
            if not 1.6 < h/w < 2.3:
                return RoomEvidence(source='unsupported_live_layout')

            bypasser = PopupBypasser(self.adb_client)
            bypasser.dump_timeout_sec = 4.0  # live 动画无法 idle 时快速切换截图证据，不等待长超时
            bypasser.deadline = min(operation_deadline, time.monotonic()+15)
            xml = bypasser.get_ui_dump()  # 一次取证只请求一次 UIAutomator，避免 live UI idle 超时
            tree = ET.fromstring(xml) if xml else None
            avatars = ([n for n in tree.iter('node')
                        if n.get('package') == DOUYIN_PACKAGE
                        and n.get('content-desc', '').endswith('的头像')]
                       if tree is not None else [])

            if len(avatars) == 1:
                # 已经处于资料卡状态：直接按实际节点坐标进入完整资料页。
                avatar = avatars[0]
                nickname = avatar.get('content-desc', '')[:-3]
                points = re.fullmatch(r'\[(\d+),(\d+)\]\[(\d+),(\d+)\]', avatar.get('bounds',''))
                if not points:
                    return RoomEvidence(nickname=nickname)
                x1,y1,x2,y2 = map(int,points.groups())
                if not (0 <= x1 < x2 <= w and 0 <= y1 < y2 <= h):
                    return RoomEvidence(nickname=nickname)
                avatar_point = ((x1+x2)//2,(y1+y2)//2)
                card_open = True
            else:
                # 当前直播布局的主播入口是顶部 user_name；没有 XML 时仅用已验证竖屏头像坐标。
                generation = getattr(self, '_navigation_generation', 0)
                already_clicked = getattr(self, '_profile_entry_clicked_generation', None) == generation
                if not already_clicked:
                    point = self._anchor_entry_point(tree, w, h) if tree is not None else None
                    if point is None:
                        # 已实测 MuMu 竖屏顶部主播头像中心；不点击昵称或关注按钮。
                        point = (int(w*.0833), int(h*.079))
                    self._adb('shell','input','tap',str(point[0]),str(point[1]))
                    self._profile_entry_clicked_generation = generation
                    # 网络慢或直播页刚完成冷启动时，资料卡动画可能晚于入口点击；
                    # 多等一小段再截图确认，不重复点击入口。
                    if not self._navigation_sleep(2.5, operation_deadline, stop_requested):
                        return RoomEvidence(source='cancelled')
                # 不再二次 UI dump。直播动画会令 UiAutomation waitForIdle 报错；
                # 截图只在确认底部资料卡出现后，才点击其头像。
                sheet_frame = self._capture_frame_array()
                avatar_point = self._profile_sheet_avatar_point(sheet_frame)
                if avatar_point is None:
                    logger.info('主播入口已点击，但截图未确认资料卡；不执行盲点')
                    # 未确认前不能把它标记为已打开；也不能发送 Back，避免误退直播页。
                    return RoomEvidence(source='anchor_card_not_ready')
                card_open = True

            before = self._adb('shell', 'dumpsys', 'activity', 'activities')
            active = re.search(
                r'(?:topResumedActivity|mResumedActivity|ResumedActivity).*?ActivityRecord\{.*?\s+u\d+\s+[^ ]*LivePlayActivity\s+t(\d+)',
                before,
            )
            if not active:
                return RoomEvidence()
            live_task = active.group(1)
            self._adb('shell', 'input', 'tap', str(avatar_point[0]), str(avatar_point[1]))
            profile_open = True
            until = min(operation_deadline, time.monotonic()+12)
            while time.monotonic() < until and not stop_requested():
                after = self._adb('shell','dumpsys','activity','activities')
                evidence = fresh_profile_evidence(before, after, active.group(1))
                if evidence is not None:
                    return evidence
                self._navigation_sleep(.5, until, stop_requested)
            return RoomEvidence()
        except Exception as exc:
            logger.warning('当前房间取证未完成，将尝试纠偏: %s', exc)
            return RoomEvidence()
        finally:
            cleanup_deadline = min(deadline, time.monotonic()+10.0)
            self._operation_deadline = cleanup_deadline
            try:
                if profile_open:
                    for _ in range(3):
                        if stop_requested() or time.monotonic() >= cleanup_deadline:
                            break
                        act = self.get_current_focus_activity() or ''
                        if 'UserProfileActivity' in act or 'login' in act.lower():
                            self._adb('shell','input','keyevent','4')
                            self._navigation_sleep(.3, cleanup_deadline, stop_requested)
                        else:
                            break
                elif card_open and not stop_requested():
                    self._adb('shell','input','keyevent','4')
                if (not fast_identity and (profile_open or card_open) and live_task
                        and not stop_requested() and time.monotonic() < cleanup_deadline):
                    returned = self._adb('shell', 'dumpsys', 'activity', 'activities')
                    active = re.search(
                        r'(?:topResumedActivity|mResumedActivity|ResumedActivity).*?ActivityRecord\{.*?\s+u\d+\s+[^ ]*LivePlayActivity\s+t(\d+)', returned)
                    if active and active.group(1) == live_task:
                        self._observation_returned_to_live = True
                        self._profile_entry_clicked_generation = None
                # 未确认资料卡出现时保留点击标记，不连点、不盲目 Back。
            except Exception as exc:
                self._observation_returned_to_live = False
                logger.warning('资料页返回未确认，保留本轮身份观察：%s', exc)
            finally:
                self._operation_deadline = old

    def wait_live_picture(self, deadline, stop_requested, *, check_overlay=True,
                          return_from_profile=False):
        """等待当前页就绪：空观测属于未知，不等同已离开直播间。

        仅取证后的调用允许退出本流程打开的资料页；已经确认错误页面时仍返回失败。
        遮挡检查与图像采样分配预算，避免UI查询吞掉两次完整截图所需的时间。
        """
        import numpy as np
        old = self._operation_deadline
        self._operation_deadline = deadline
        previous = None
        last_problem = 'render_timeout'
        backs = 0
        overlay_checked = not check_overlay
        try:
            while time.monotonic() < deadline and not stop_requested():
                if deadline-time.monotonic() < 1.0:
                    break
                act = self.get_current_focus_activity() or ''
                if not act:
                    last_problem = 'page_probe_unavailable'
                    self._navigation_sleep(.5, deadline, stop_requested)
                    continue
                if 'LivePlayActivity' not in act:
                    if return_from_profile and backs < 3 and ('UserProfileActivity' in act or 'login' in act.lower()):
                        self._adb('shell', 'input', 'keyevent', '4')
                        backs += 1
                        self._navigation_sleep(.6, deadline, stop_requested)
                        continue
                    self.last_gate_reason = 'login_blocked' if 'login' in act.lower() else 'navigation_failed'
                    return False
                if not overlay_checked:
                    # 15秒检查/返回遮挡，至少留下10秒给两次截图；不以毫秒余额启动探针。
                    overlay_deadline = min(deadline-10, time.monotonic()+15)
                    if overlay_deadline-time.monotonic() < 2:
                        last_problem = 'page_probe_unavailable'
                        break
                    if not self.dismiss_live_overlay(overlay_deadline, stop_requested):
                        self.last_gate_reason = 'overlay_not_recovered'
                        return False
                    overlay_checked = True
                    # 返回操作后重新读取Activity再采样，不使用点击前的页面状态。
                    continue
                frame = self._capture_frame_array()
                if frame is None:
                    last_problem = 'picture_probe_unavailable'
                else:
                    last_problem = 'render_timeout'
                    h,w = frame.shape[:2]
                    roi = frame[int(h*.15):int(h*.75),int(w*.08):int(w*.85):2]
                    if previous is not None and previous.shape == roi.shape:
                        motion = float(np.mean(np.abs(roi.astype(np.int16)-previous.astype(np.int16)) > 15))
                        if motion > .003 and float(np.std(roi)) > 5:
                            self.last_gate_reason = ''
                            return not stop_requested()
                    previous = roi.copy()
                self._navigation_sleep(.4, deadline, stop_requested)
            self.last_gate_reason = 'cancelled' if stop_requested() else last_problem
            return False
        finally:
            self._operation_deadline = old

    def observe_account_expiry(self, callback):
        self.adb_client.on_account_expired = callback

    def inspect_live_surface(self, timeout_sec=5.0, *, include_video_surface=False):
        """后台只读探针：读取窗口焦点，按需合并独立视频层帧号查询，不等待页面空闲。"""
        deadline = time.monotonic() + timeout_sec
        revision = getattr(self, '_focus_revision', 0)

        def read(*shell_args):
            remaining = deadline - time.monotonic()
            if remaining < .2:
                return ''
            try:
                result = self.adb_client.run_adb('shell', *shell_args,
                    timeout=max(.001, remaining - .2), observer='页面', generation=getattr(self, 'capture_generation', 0))
                if result.exit_code == 0:
                    return result.stdout or ''
            except Exception as exc:
                logger.debug('窗口状态不可读取: %s', exc)
            return ''

        focus = parse_focus(read('dumpsys', 'input'))
        window = ''
        video_layers = None
        if focus and LIVE_ACTIVITY in focus.activity:
            if include_video_surface and re.fullmatch(r'[a-fA-F0-9]{3,16}', focus.window_id):
                # 合并窗口详情与端侧过滤后的 SurfaceFlinger 视频层查询为单条复合命令，维持稳态 ADB 启停零增长。
                combo = read(
                    f"dumpsys window {focus.window_id}; echo {SURFACE_VIDEO_SPLIT}; "
                    f"dumpsys SurfaceFlinger | grep -F -A 4 '{VIDEO_SURFACE_MARKER}'; true"
                )
                if SURFACE_VIDEO_SPLIT in combo:
                    window, sf_raw = combo.split(SURFACE_VIDEO_SPLIT, 1)
                    video_layers = parse_live_video_surface(sf_raw)
                else:
                    window = combo
            else:
                window = read('dumpsys', 'window', focus.window_id)
        surface = classify_live_surface(window, focus)
        # 仅在焦点版本变化或检测到遮挡面板需发返回键时按 deadline 作废；无遮挡且已完整返回的结果不因轻微越界丢弃。
        stale_overlay = bool(surface.overlay and (parse_focus(read('dumpsys', 'input')) != focus or time.monotonic() > deadline))
        if stale_overlay or revision != getattr(self, '_focus_revision', 0):
            surface = classify_live_surface('', None)
            video_layers = None
        if not (surface.available and not surface.overlay and LIVE_ACTIVITY in surface.activity):
            video_layers = None
        logger.info("页面探针 代次=%s 证据年龄毫秒=%.1f 可用=%s", getattr(self,"capture_generation",0),
                    (time.monotonic()-deadline+timeout_sec)*1000, surface.available)
        if not surface.available:
            # 独立 WARNING 行：避免在 TaskDiagnostics 按行号分钟汇总时被同分钟正常 INFO 探针吞掉失焦现场。
            logger.warning(
                "页面探针不可用 代次=%s %s markers=%s",
                getattr(self, "capture_generation", 0),
                _focus_summary(focus),
                list(surface.markers),
            )
        notify = getattr(self.adb_client, "on_account_expired", None)
        if (notify and surface.available and focus and focus.component.split("/", 1)[0] == DOUYIN_PACKAGE
                and focus.owns_component_window and surface.activity.endswith((
                    ".LoginExpiredActivity", ".AccountExpiredActivity", ".AccountKickedOutActivity"))):
            notify()
        douyin_home = bool(surface.available and focus and focus.component.split('/', 1)[0] == DOUYIN_PACKAGE
                           and surface.activity == DOUYIN_PACKAGE + '.main.MainActivity')
        return {'activity': surface.activity, 'douyin_home': douyin_home, 'overlay': surface.overlay,
                'markers': list(surface.markers), 'ui_available': surface.available,
                'video_layers': video_layers, 'observed_at': time.time()}

    def capture_player_stall_diagnostics(self, timeout_sec: float = 2.0) -> str:
        """仅在确认播放器视频层停播瞬间以短预算采集音轨摘要与近期 logcat，分别限长适配 4KB 日志行。"""
        budget = max(0.5, min(float(timeout_sec), 2.0))
        cmd = (
            "dumpsys media.audio_flinger | grep -E 'aweme|AudioOut|Standby|Active tracks|Client' | head -n 40; "
            f"echo {STALL_DIAG_SPLIT}; logcat -d -t 150; true"
        )
        try:
            result = self.adb_client.run_adb(
                'shell', cmd, timeout=budget, observer='停播黑匣子',
                generation=getattr(self, 'capture_generation', 0),
            )
            if result.exit_code != 0:
                return ''
            raw = (result.stdout or '').strip()
            if not raw:
                return ''
            if STALL_DIAG_SPLIT in raw:
                audio_part, logcat_part = raw.split(STALL_DIAG_SPLIT, 1)
                audio_part = audio_part.strip()[:STALL_DIAG_AUDIO_MAX_CHARS]
                logcat_part = logcat_part.strip()[-STALL_DIAG_LOGCAT_MAX_CHARS:]
                return f"audio=[{audio_part}] logcat=[{logcat_part}]"
            return raw[-(STALL_DIAG_AUDIO_MAX_CHARS + STALL_DIAG_LOGCAT_MAX_CHARS):]
        except Exception as exc:
            logger.debug('播放器停播黑匣子采集跳过: %s', exc)
            return ''

    def inspect_live_identity(self, deadline, stop_requested=lambda: False):
        """运行期只读观察：独立预算，无点击、缓存和主导航状态写入。"""
        from src.worker.runtime_identity import IdentityObservation
        started, wall = time.monotonic(), time.time()
        revision = getattr(self, '_focus_revision', 0)
        generation = getattr(self, 'capture_generation', 0)

        def read(*target):
            remaining = deadline - time.monotonic()
            if stop_requested() or remaining <= 0:
                raise TimeoutError('identity_probe_deadline')
            result = self.adb_client.run_adb('shell', *target, timeout=max(.001, remaining - .2),
                observer='身份', generation=generation)
            if result.exit_code:
                raise RuntimeError('identity_probe_failed')
            return result.stdout or ''

        evidence, reason = None, 'room_evidence_unavailable'
        before = after = None
        parse_ms = 0.
        try:
            # 合并 dumpsys input + activity + input 为单条复合 shell 命令，减少 ADB 进程启停与锁争抢。
            combo = read(
                f"dumpsys input; echo {IDENTITY_SPLIT_1}; "
                f"dumpsys activity {LIVE_COMPONENT}; echo {IDENTITY_SPLIT_2}; dumpsys input"
            )
            if IDENTITY_SPLIT_1 in combo and IDENTITY_SPLIT_2 in combo:
                raw_before, rest = combo.split(IDENTITY_SPLIT_1, 1)
                top, raw_after = rest.split(IDENTITY_SPLIT_2, 1)
                before = parse_focus(raw_before)
                after = parse_focus(raw_after)
                need_top_fallback = bool(before and before.component != LIVE_COMPONENT)
            else:
                # 兼容旧测试替身按单条 dumpsys 输出依次返回的情况。
                before = parse_focus(combo)
                top, after, need_top_fallback = '', None, True

            if not (before and before.component.split('/', 1)[0] == DOUYIN_PACKAGE
                    and before.activity.endswith('.LivePlayActivity') and before.owns_component_window):
                reason = 'page_probe_unavailable'
            else:
                if need_top_fallback:
                    top = read('dumpsys', 'activity', before.component)
                if after is None:
                    after = parse_focus(read('dumpsys', 'input'))
                if before != after:
                    reason = 'page_changed'
                else:
                    parse_start = time.monotonic()
                    evidence = focused_room_evidence(top, before)
                    parse_ms = (time.monotonic() - parse_start) * 1000
                    reason = '' if evidence else 'room_evidence_unavailable'
        except Exception as exc:
            reason = 'identity_probe_timeout' if isinstance(exc, (TimeoutError, subprocess.TimeoutExpired)) else 'identity_probe_failed'
        finished = time.monotonic()
        if revision != getattr(self, '_focus_revision', 0):
            evidence, reason = None, 'page_changed'
        if finished > deadline or stop_requested():
            evidence, reason = None, 'identity_probe_timeout'
        logger.info("身份探针 代次=%s 解析毫秒=%.1f 证据年龄毫秒=%.1f 结果=%s",
                    getattr(self,"capture_generation",0), parse_ms, (finished-started)*1000, reason or "有证据")
        # 失焦与焦点变化各自走独立 WARNING 行，避免被同分钟正常 INFO 探针汇总覆盖正文。
        if reason == 'page_probe_unavailable':
            logger.warning("身份探针失焦 代次=%s 原因=page_probe_unavailable %s", generation, _focus_summary(before))
        elif reason == 'page_changed':
            logger.warning(
                "身份探针焦点变化 代次=%s 原因=page_changed before=(%s) after=(%s)",
                generation,
                _focus_summary(before),
                _focus_summary(after),
            )
        return IdentityObservation(evidence, reason, started, finished, wall, time.time())

    def dismiss_live_overlay(self, deadline, stop_requested, *, require_observed_clear=False):
        old = getattr(self, '_operation_deadline', None)
        self._operation_deadline = min(old, deadline) if old is not None else deadline
        try:
            return self._dismiss_live_overlay(self._operation_deadline, stop_requested,
                                               require_observed_clear=require_observed_clear)
        finally:
            self._operation_deadline = old

    def _dismiss_live_overlay(self, deadline, stop_requested, *, require_observed_clear=False):
        """只在新鲜窗口证据确认面板持有焦点时发送 BACK；关闭后必须再次观察。

        每次 BACK 前都重新读取焦点：面板若已自行关闭，BACK 会退出直播间。
        最多两次 BACK，所有复检共享截止时间。
        require_observed_clear 用于运行期验收，必须读到面板已消失的窗口证据。
        """
        backs = 0
        for _ in range(6):
            if stop_requested() or time.monotonic() >= deadline:
                return False
            current = self.inspect_live_surface(
                timeout_sec=max(.001, min(5, deadline-time.monotonic())))
            activity = current.get('activity', '')
            if activity and 'LivePlayActivity' not in activity:
                return False
            if not current.get('overlay'):
                if current.get('ui_available'):
                    return True
                if not require_observed_clear and backs == 0:
                    return True  # 初次准入未知不盲点；后续画面与周期探针仍继续。
                self._navigation_sleep(.3, deadline, stop_requested)
                continue
            if backs >= 2:
                return False
            if stop_requested() or time.monotonic()>=deadline:return False
            logger.info('关闭直播面板窗口: %s，使用返回键', ' '.join(current.get('markers', [])))
            self._adb('shell', 'input', 'keyevent', '4',
                      timeout=min(2, max(.001, deadline-time.monotonic())))
            backs += 1
            if not self._navigation_sleep(.6, deadline, stop_requested):
                return False
        return False

    def dismiss_login_prompt(self, deadline, stop_requested):
        """录中或准备期遇独立登录页时优先原地安全关闭并确认回到直播页。"""
        old = getattr(self, '_operation_deadline', None)
        self._operation_deadline = min(old, deadline) if old is not None else deadline
        try:
            return self._dismiss_login_prompt(self._operation_deadline, stop_requested)
        finally:
            self._operation_deadline = old

    def _dismiss_login_prompt(self, deadline, stop_requested):
        """每次 BACK 前复核新鲜焦点确在登录页；2 次 BACK 无效时补试 1 次白名单点击跳过／关闭。"""
        from src.worker.popup_bypasser import LOGIN_DISMISS_PATTERNS
        backs = 0
        popup_tried = False
        for _ in range(7):
            if stop_requested() or time.monotonic() >= deadline:
                return False
            current = self.inspect_live_surface(
                timeout_sec=max(.001, min(5, deadline - time.monotonic())))
            activity = current.get('activity', '') or ''
            if 'LivePlayActivity' in activity:
                if current.get('overlay'):
                    return False
                if current.get('ui_available'):
                    return True
                if not self._navigation_sleep(.3, deadline, stop_requested):
                    return False
                continue
            if not activity:
                if not self._navigation_sleep(.3, deadline, stop_requested):
                    return False
                continue
            if 'login' not in activity.lower():
                return False
            if backs < 2:
                if stop_requested() or time.monotonic() >= deadline:
                    return False
                logger.info('关闭独立登录提示页: activity=%s，使用返回键 (%d/2)', activity, backs + 1)
                self._adb('shell', 'input', 'keyevent', '4',
                          timeout=min(2, max(.001, deadline - time.monotonic())))
                backs += 1
                if not self._navigation_sleep(.6, deadline, stop_requested):
                    return False
                continue
            if popup_tried:
                return False
            popup_tried = True
            if not self._dismiss_whitelisted_popup(
                min(deadline, time.monotonic() + 6.5),
                patterns=LOGIN_DISMISS_PATTERNS,
                dump_timeout_sec=4.0,
            ):
                return False
            if not self._navigation_sleep(.6, deadline, stop_requested):
                return False
        return False

    def dismiss_embedded_popup(self, deadline, stop_requested):
        """录中内嵌静态白底卡片的尽力安全消解：仅命中白名单才点击，绝不发 BACK。"""
        from src.worker.popup_bypasser import EMBEDDED_POPUP_PATTERNS
        if stop_requested() or time.monotonic() >= deadline:
            return False
        current = self.inspect_live_surface(
            timeout_sec=max(.001, min(3.0, deadline - time.monotonic())))
        activity = current.get('activity', '') or ''
        if not (current.get('ui_available') and 'LivePlayActivity' in activity and not current.get('overlay')):
            return False
        if stop_requested() or time.monotonic() >= deadline:
            return False
        return self._dismiss_whitelisted_popup(
            min(deadline, time.monotonic() + 6.5),
            patterns=EMBEDDED_POPUP_PATTERNS,
            dump_timeout_sec=4.0,
        )
