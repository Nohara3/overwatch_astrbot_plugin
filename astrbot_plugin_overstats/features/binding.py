"""绑定相关指令逻辑。"""
import asyncio
import logging
from astrbot.api.event import AstrMessageEvent

logger = logging.getLogger("astrbot")


async def dashen_bind(plugin, event: AstrMessageEvent, bnet_id: str):
    """绑定战网账号，格式：/绑定 Player#12345。"""
    CMD = '绑定'
    user_id = event.get_sender_id()
    new_bind_id = (bnet_id or '').strip().lstrip('@').replace('＃', '#')
    nickname = plugin._get_bot_nickname(event)
    if nickname and new_bind_id.lower().startswith(nickname.lower()):
        new_bind_id = new_bind_id[len(nickname):]
    if not new_bind_id or ('#' not in new_bind_id and '＃' not in new_bind_id):
        yield plugin._plain_error_result(event, '❌ 战网 ID 格式不正确（区分大小写）\n示例：绑定 昵称#12345')
        if plugin.monitor:
            asyncio.ensure_future(plugin.monitor.record_command(CMD, False))
        return
    old_bind_id = await plugin._get_user_bind_id(user_id)
    await plugin._set_user_bind_id(user_id, new_bind_id)
    if plugin.monitor:
        asyncio.ensure_future(plugin.monitor.record_command(CMD, True))
    if not old_bind_id:
        yield event.plain_result(f'✅ 绑定成功：{new_bind_id}')
    elif old_bind_id == new_bind_id:
        yield event.plain_result(f'✅ 你已绑定该账号：{new_bind_id}')
    else:
        yield event.plain_result(f'✅ 已更新绑定：{new_bind_id}')
