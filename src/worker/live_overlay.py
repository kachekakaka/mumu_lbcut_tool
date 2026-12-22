"""直播内遮挡面板的只读识别：读取窗口管理器状态，不等待页面空闲。

MuMu Android 15 的直播页持续刷新，UIAutomator 等不到空闲状态，几乎取不到页面结构。
实机中抖音直播面板（如主播资料卡）是挂在 LivePlayActivity 上的独立应用窗口，并持有输入焦点；
只有这种情况下 BACK 才只送达面板，不会退出直播间。
"""
from dataclasses import dataclass
import re

PACKAGE = 'com.ss.android.ugc.aweme'
LIVE_ACTIVITY = 'LivePlayActivity'
PANEL_WINDOW = 'live_panel_window'
VIDEO_SURFACE_MARKER = 'SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)'

_HEADER = re.compile(r'^  Window #\d+ Window\{(\w+) u\d+ ([^}]*)\}:[ \t]*$', re.M)
_LAYER_ID = re.compile(r'(#\d+)')
_FRAME_NUM = re.compile(r'\bframe=(\d+)\b')


@dataclass(frozen=True)
class AppWindow:
    window_id: str
    title: str
    package: str
    window_type: str
    activity_record: str
    visible: bool
    frame: str


@dataclass(frozen=True)
class LiveSurface:
    activity: str
    overlay: str | None
    markers: tuple[str, ...]
    available: bool


def parse_windows(text: str) -> list[AppWindow]:
    """解析按焦点窗口编号取得的 Window 详情。"""
    text = (text or '').replace('\r', '')
    heads = list(_HEADER.finditer(text))
    windows = []
    for index, head in enumerate(heads):
        end = heads[index + 1].start() if index + 1 < len(heads) else len(text)
        body = text[head.end():end]

        def field(pattern):
            match = re.search(pattern, body)
            return match.group(1) if match else ''
        windows.append(AppWindow(
            window_id=head.group(1), title=head.group(2),
            package=field(r'\bpackage=(\S+)'), window_type=field(r'\bty=(\w+)'),
            activity_record=field(r'mActivityRecord=ActivityRecord\{(\w+)'),
            visible=bool(re.search(r'^\s*isVisible=true\s*$', body, re.M)),
            frame=field(r'\bframe=(\[-?\d+,-?\d+\]\[-?\d+,-?\d+\])')))
    return windows


@dataclass(frozen=True)
class InputFocus:
    display: int
    user: int
    window_id: str
    title: str
    record: str
    component: str
    task: str

    @property
    def activity(self):
        package, name = self.component.split('/', 1)
        return package + name if name.startswith('.') else name

    @property
    def owns_component_window(self):
        package = self.component.split('/', 1)[0]
        return self.title in (self.component, f'{package}/{self.activity}')


def parse_focus(text: str) -> InputFocus | None:
    """只认 InputDispatcher 当前焦点分区，不采信历史事件或其他显示屏。"""
    text = (text or '').replace('\r', '')
    active = re.findall(r'^[ \t]*FocusedDisplayId:[ \t]*(\d+)[ \t]*$', text, re.M)
    if len(active) != 1:
        return None
    def current(section):
        blocks = re.findall(r'^[ \t]*' + section + r':[ \t]*\n((?:[ \t]+displayId=[^\n]*\n?)*)', text, re.M)
        if len(blocks) != 1:
            return None
        names = re.findall(r"^[ \t]*displayId=" + active[0] + r", name='([^'\n]+)'", blocks[0], re.M)
        return names[0] if len(names) == 1 else None
    app = re.fullmatch(r'ActivityRecord\{([\da-fA-F]+) u(\d+) ([\w.$]+/[\w.$]+) t(\d+)(?: [^}]*)?\}',
                       current('FocusedApplications') or '')
    window = re.fullmatch(r'([\da-fA-F]{3,16}) (.+)', current('FocusedWindows') or '')
    if not app or not window:
        return None
    return InputFocus(int(active[0]), int(app[2]), window[1], window[2], app[1], app[3], app[4])


def classify_live_surface(windows_text: str, focus: InputFocus | None) -> LiveSurface:
    """焦点在直播 Activity 的非基础窗口上才算遮挡面板；证据不一致一律视为未知。"""
    if focus is None:
        return LiveSurface('', None, (), False)
    activity = focus.activity
    if LIVE_ACTIVITY not in activity:
        return LiveSurface(activity, None, (), focus.owns_component_window)
    focused = next((w for w in parse_windows(windows_text) if w.window_id == focus.window_id), None)
    if focused is None or focused.package != PACKAGE:
        # 焦点为空（切换中）或在系统窗口上：BACK 去向不确定，不能当作干净页面。
        return LiveSurface(activity, None, ('focus=' + (focused.title if focused else 'none'),), False)
    if focused.activity_record != focus.record:
        return LiveSurface(activity, None, ('focus_record_mismatch',), False)
    if not focused.visible:
        return LiveSurface(activity, None, ('focus_not_visible',), False)
    if focused.window_type == 'BASE_APPLICATION':
        return LiveSurface(activity, None, (), focus.owns_component_window and LIVE_ACTIVITY in focused.title)
    if focused.window_type not in ('APPLICATION', 'APPLICATION_PANEL', 'APPLICATION_ATTACHED_DIALOG',
                                    'APPLICATION_SUB_PANEL', 'APPLICATION_ABOVE_SUB_PANEL'):
        return LiveSurface(activity, None, ('window_type=' + focused.window_type,), False)
    return LiveSurface(activity, PANEL_WINDOW,
                       ('type=' + focused.window_type, 'frame=' + focused.frame), True)


def parse_live_video_surface(text: str) -> dict[str, int]:
    """解析非镜像抖音直播独立视频图层（SurfaceView BLAST）的 frame 计数，绝不跨层串读。"""
    if not text:
        return {}
    lines = text.replace('\r', '').splitlines()
    layers: dict[str, int] = {}
    for index, line in enumerate(lines):
        if VIDEO_SURFACE_MARKER not in line or 'mirrored' in line:
            continue
        frame_match = _FRAME_NUM.search(line)
        if not frame_match:
            for attr in lines[index + 1:index + 5]:
                stripped = attr.strip()
                if (not stripped or stripped == '--' or stripped.startswith('Layer [')
                        or 'SurfaceView[' in attr or 'mirrored' in attr):
                    break
                frame_match = _FRAME_NUM.search(attr)
                if frame_match:
                    break
        if not frame_match:
            continue
        id_match = _LAYER_ID.search(line)
        key = id_match.group(1) if id_match else line.strip()
        layers[key] = int(frame_match.group(1))
    return layers
