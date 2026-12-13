"""原子保存结束时保留最初的写入错误，清理日志不含路径和文件内容。"""
import logging
import sys


def discard_temp(path, handle=None):
    primary = sys.exc_info()[1]
    errors = []
    if handle is not None and not handle.closed:
        try:
            handle.close()
        except OSError as exc:
            errors.append(exc)
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        errors.append(exc)
    for error in errors:
        note = f"临时文件清理失败（{type(error).__name__}，系统错误 {getattr(error, 'winerror', None) or error.errno}）"
        logging.getLogger(__name__).warning(note)
        if primary is not None:
            primary.add_note(note)
    if errors and primary is None:
        raise errors[0]
