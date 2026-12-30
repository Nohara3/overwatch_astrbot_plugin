"""提示文案构造（纯字符串处理，不做格式化/不触碰平台）。

平台相关的 markdown 标签转换由 platform 层负责。
"""

from __future__ import annotations

import re

GET_IMAGE_TAG = '<qqbot-cmd-input text="获取图片 " show="获取图片" reference="false" />'

# 战网 ID：Name#12345（兼容全角 ＃）
_BNET_RE = re.compile(r"[A-Za-z0-9_\-]{2,16}[#＃]\d{4,8}")


def extract_bnet_id(text: str) -> str:
    """从指令文本中提取战网 ID（无 IO，可在提示发送前同步调用）。"""
    if not text:
        return ""
    m = _BNET_RE.search(text)
    return m.group(0) if m else ""


def command_label(command_text: str) -> str:
    """取指令首个词作为标签文本；空文本回落为「指令」。"""
    parts = (command_text or "").strip().split()
    return parts[0] if parts else "指令"


def build_cmd_tag(command_text: str) -> str:
    """把指令文本转为 QQ 官方可点击指令标签（非官方平台由 platform 层降级为纯文本）。"""
    label = command_label(command_text)
    return f'<qqbot-cmd-input text="{label} " show="{label}" reference="false" />'


def build_timeout_warning_text(
    *,
    bnet_id: str,
    cmd_tag: str,
    running: int,
    congested: bool,
    get_tag: str = GET_IMAGE_TAG,
) -> str:
    """4:50 超时预警（「仍在生成中」）。

    running 为当前全局执行中的指令条数（轻/重两池合计）；
    congested（running 达拥堵阈值）时告知服务繁忙，否则只给取回指引。
    """
    head = f"⏳ 你的「{cmd_tag}」仍在生成中，"
    if congested:
        tail = f"当前查询人数较多（约 {running} 条执行中），若未收到图片请稍后点 {get_tag} 取回。"
    else:
        tail = f"若稍后未收到图片，请 @机器人 点 {get_tag} 取回（图片保留 24 小时）。"
    return head + tail + "\n💡 私聊查询或开启机器人的「允许主动发送消息」权限可减少超时漏图。"
