"""目标直播间身份核验状态定义。"""
from enum import Enum


class IdentityStatus(str, Enum):
    """身份核验三态判定。"""
    VERIFIED = "VERIFIED"        # 身份匹配通过
    MISMATCH = "MISMATCH"        # 确诊错房（绝对不可放行）
    UNCONFIRMED = "UNCONFIRMED"  # 证据不足无法确认
