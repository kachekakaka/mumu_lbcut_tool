"""开录前及运行期安全白名单弹窗穿透器。"""
import logging
import re
import time
import uuid
import xml.etree.ElementTree as ET
from typing import Iterable

from src.worker.adb_client import AdbDeviceClient
from src.mvp.ui_dump import ui_dump_args

logger = logging.getLogger("PopupBypasser")

_BOUNDS_RE = re.compile(r"\[(\d+),(\d+)\]\[(\d+),(\d+)\]")
_A11Y_ROLE_SUFFIX_RE = re.compile(r"(?:[\s,，]+按钮|按钮)$")

_YOUTH_RULE = (r"青少年模式|未成年人模式", r"不再提醒|我知道了|暂不开启|取消")
_UPDATE_RULE = (r"更新|发现新版本", r"以后再说|暂不更新|取消")
_EMBEDDED_UPDATE_RULE = (r"发现新版本", r"以后再说|暂不更新|取消")
_PRIVACY_RULE = (r"服务协议|隐私政策", r"同意并继续|同意|我知道了")
_FRIENDS_RULE = (r"通讯录|朋友推荐|发现抖音朋友", r"拒绝|暂不|取消|关闭")
_NOTIFICATION_RULE = (r"向您发送通知", r"不允许")
_SYSTEM_PERMISSION_RULE = (
    r"位置信息|定位|访问.*(?:照片|媒体|文件|存储)|拨打和管理电话|设备信息|拍摄照片|录制视频|录制音频|悬浮窗",
    r"不允许|拒绝|禁止|暂不开启|取消",
)

# 登录引导页与半屏引导卡的非登录安全退出白名单（严禁匹配继续／登录／同意）
LOGIN_DISMISS_PATTERNS: tuple[tuple[str, str], ...] = (
    (r"登录后体验完整功能|登录后.*(?:推荐|精彩|互动)|登录发现更多精彩", r"跳过|关闭|暂不登录|以后再说|暂不"),
    (r"一键登录|手机号登录|密码登录|扫码登录|验证并登录|其他方式登录", r"跳过|关闭|暂不登录|以后再说|暂不"),
)

# 录中内嵌静态白底弹窗安全子集（不含协议规则，版本更新仅认“发现新版本”防误伤歌单文字）
EMBEDDED_POPUP_PATTERNS: tuple[tuple[str, str], ...] = (
    _YOUTH_RULE,
    _EMBEDDED_UPDATE_RULE,
    _FRIENDS_RULE,
    *LOGIN_DISMISS_PATTERNS,
)


def _parse_bounds(raw: str) -> tuple[int, int, int, int] | None:
    match = _BOUNDS_RE.fullmatch((raw or "").strip())
    if not match:
        return None
    x1, y1, x2, y2 = (int(group) for group in match.groups())
    if x1 < 0 or y1 < 0 or x2 <= x1 or y2 <= y1:
        return None
    return x1, y1, x2, y2


def _bounds_area(bounds: tuple[int, int, int, int]) -> int:
    return (bounds[2] - bounds[0]) * (bounds[3] - bounds[1])


def _resolve_tap_bounds(
    node: ET.Element,
    parent_map: dict[ET.Element, ET.Element],
    screen_area: int,
) -> tuple[int, int, int, int] | None:
    own = _parse_bounds(node.get("bounds", ""))
    if node.get("clickable") == "true" and own is not None:
        return own
    if node.get("clickable") == "false":
        own_area = _bounds_area(own) if own is not None else 0
        ancestor = parent_map.get(node)
        for _ in range(3):
            if ancestor is None or ancestor.tag != "node":
                break
            if ancestor.get("clickable") == "true":
                parent_bounds = _parse_bounds(ancestor.get("bounds", ""))
                if parent_bounds is not None:
                    parent_area = _bounds_area(parent_bounds)
                    within_screen = screen_area <= 0 or parent_area < screen_area * 0.25
                    within_own = own_area <= 0 or parent_area <= own_area * 12
                    if within_screen and within_own:
                        return parent_bounds
            ancestor = parent_map.get(ancestor)
    return own


class PopupBypasser:
    """自动检测并穿透白名单干扰弹窗，仅执行非登录安全关闭点击。"""

    # 开录前完整白名单（8 类：原 5 类 + 系统权限框 + 游客引导卡 + 登录页安全退出）
    WHITELIST_PATTERNS: tuple[tuple[str, str], ...] = (
        _YOUTH_RULE,
        _UPDATE_RULE,
        _PRIVACY_RULE,
        _FRIENDS_RULE,
        _NOTIFICATION_RULE,
        _SYSTEM_PERMISSION_RULE,
        *LOGIN_DISMISS_PATTERNS,
    )

    def __init__(self, adb_client: AdbDeviceClient):
        self.adb = adb_client
        self.deadline = None
        self.dump_timeout_sec = 5.0

    def _budget(self, maximum: float) -> float:
        if self.deadline is None:
            return maximum
        remaining = self.deadline - time.monotonic()
        if remaining < 1.0:
            raise TimeoutError("弹窗探针总预算耗尽")
        return min(maximum, remaining)

    def get_ui_dump(self) -> str:
        """通过系统 32 位入口导出；正常退出后才读取本次唯一 XML。"""
        remote = '/sdcard/wp_ui_' + uuid.uuid4().hex + '.xml'
        try:
            # UUID 路径确保不会误读历史文件；不回退到会在退出阶段崩溃的默认入口。
            result = self.adb.run_adb(
                *ui_dump_args(remote),
                timeout=self._budget(self.dump_timeout_sec + 2.0),
                check=False,
            )
            if result.exit_code != 0:
                logger.debug('32 位 UI 导出失败，exit=%s：%s', result.exit_code, result.stderr)
                return ''

            read_result = self.adb.run_adb(
                'shell', 'cat', remote,
                timeout=self._budget(3.0),
                check=False,
            )
            if read_result.exit_code != 0:
                return ''
            output = read_result.stdout or ''
            begin = output.find('<hierarchy')
            end = output.rfind('</hierarchy>')
            if begin < 0 or end < begin:
                return ''
            xml = output[begin:end + len('</hierarchy>')]
            root = ET.fromstring(xml)
            if root.tag != 'hierarchy' or not any(node.tag == 'node' for node in root.iter()):
                return ''
            notify = getattr(self.adb, "on_account_expired", None)
            if notify and any(node.get("package") == "com.ss.android.ugc.aweme" and
                    re.search(r"dialog|alert|login|account|android:id/message", node.get("resource-id",""), re.I) and
                    re.fullmatch(r"(?:你的|您的)?(?:账号已在其他设备登录|登录(?:状态|信息)?已(?:过期|失效)|账号已退出登录)"
                                 r"(?:[，,。 ]*请重新登录)?[。！!]?", node.get("text", "").strip())
                    for node in root.iter("node")):
                notify()
            return xml
        except Exception as exc:
            logger.debug('本次页面结构不可读取: %s', exc)
            return ''
        finally:
            # 每次使用唯一文件名，清理失败也不会污染下一轮读取。
            try:
                self.adb.run_adb('shell', 'rm', '-f', remote, timeout=1.5)
            except Exception:
                pass

    def detect_and_dismiss_popups(
        self,
        patterns: Iterable[tuple[str, str]] | None = None,
    ) -> bool:
        """检测并尝试穿透当前屏幕上的白名单干扰弹窗。

        仅在页面文本命中白名单弹窗语境、且存在精确匹配安全关闭词的文本或
        content-desc 节点时执行点击；无弹窗或无法安全穿透返回 False。
        """
        ui_xml = self.get_ui_dump()
        if not ui_xml:
            return False

        try:
            root = ET.fromstring(ui_xml)
        except ET.ParseError:
            return False

        nodes = list(root.iter("node"))
        if not nodes:
            return False

        parent_map = {child: parent for parent in root.iter() for child in parent}
        screen_area = 0
        for child in root:
            if child.tag == "node":
                top_bounds = _parse_bounds(child.get("bounds", ""))
                if top_bounds is not None:
                    screen_area = max(screen_area, _bounds_area(top_bounds))

        context_parts: list[str] = []
        for node in nodes:
            for attr in ("text", "content-desc"):
                val = (node.get(attr) or "").strip()
                if val:
                    context_parts.append(val)
        page_text = "\n".join(context_parts)
        if not page_text:
            return False

        active_patterns = tuple(self.WHITELIST_PATTERNS if patterns is None else patterns)
        for popup_re, btn_re in active_patterns:
            if not re.search(popup_re, page_text):
                continue
            logger.info("检测到已知白名单弹窗: pattern='%s'", popup_re)
            for node in nodes:
                raw_text = (node.get("text") or "").strip()
                raw_desc = (node.get("content-desc") or "").strip()
                # Android 无障碍常为图标节点附加“，按钮”/", 按钮"/"按钮"尾缀（如抖音登录页“关闭，按钮”），
                # 仅对 content-desc 剥离角色尾缀后仍按整词 fullmatch 核验，防止误点复合文案。
                norm_desc = _A11Y_ROLE_SUFFIX_RE.sub("", raw_desc).strip() if raw_desc else ""
                labels = [raw_text, raw_desc, norm_desc]
                matched_label = next((lbl for lbl in labels if lbl and re.fullmatch(btn_re, lbl)), "")
                if not matched_label:
                    continue
                bounds = _resolve_tap_bounds(node, parent_map, screen_area)
                if bounds is None:
                    continue
                cx = (bounds[0] + bounds[2]) // 2
                cy = (bounds[1] + bounds[3]) // 2
                logger.info(
                    "命中白名单关闭按钮: label='%s', 坐标=(%d, %d)，执行穿透点击...",
                    matched_label, cx, cy,
                )
                try:
                    tap_res = self.adb.run_adb(
                        "shell", "input", "tap", str(cx), str(cy),
                        timeout=self._budget(3.0),
                    )
                except Exception as exc:
                    logger.debug("白名单弹窗点击失败或预算耗尽: %s", exc)
                    return False
                if getattr(tap_res, "exit_code", 0) != 0:
                    logger.debug("白名单弹窗点击返回非零退出码: %s", getattr(tap_res, "exit_code", None))
                    return False
                return True

        return False
