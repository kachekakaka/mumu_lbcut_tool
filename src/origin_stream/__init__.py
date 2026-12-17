"""旁路录制。常驻进程仅处理压缩包，编解码库由收尾进程独占。"""

MIB = 1024 ** 2
GIB = 1024 ** 3
VOLUME_TARGET_BYTES = 3 * GIB
VOLUME_MAX_BYTES = 315 * GIB // 100
