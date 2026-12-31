"""群组配置 / 全量消息适配 类指令逻辑。"""
import asyncio
import logging
from astrbot.api.event import AstrMessageEvent

logger = logging.getLogger("astrbot")


async def group_config_cmd(plugin, event: AstrMessageEvent, action: str = '', value: str = ''):
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 群设置仅限管理员本人使用')
        return
    if not plugin._is_group_message(event):
        yield event.plain_result('⚠️ 此指令仅支持在群聊中使用')
        return
    group_id = plugin._get_group_id(event)
    if not group_id:
        yield event.plain_result('❌ 无法获取群组信息')
        return
    await plugin._ensure_group_config_loaded()
    cfg = plugin._get_group_feature_config(group_id)
    if not action:
        if plugin.monitor:
            asyncio.ensure_future(plugin.monitor.record_command('群设置', True))
        dp_status = '开' if cfg.get('daily_prompt_skip', False) else '关'
        an_status = '开' if cfg.get('append_notice', True) else '关'
        text = (
            f'📋 本群设置：\n'
            f'• 首次提示后不再提示：{dp_status}\n'
            f'• 出错时追加提示：{an_status}\n'
            f'修改示例：群设置 提示 关 / 群设置 追加提示 开'
        )
        yield event.plain_result(text)
        return
    feature_map = {'提示': 'daily_prompt_skip', '首次提示': 'daily_prompt_skip', '追加提示': 'append_notice', '追加': 'append_notice', '交互提示': 'append_notice'}
    action_map = {'开': True, '开启': True, 'on': True, 'true': True, '1': True, '关': False, '关闭': False, 'off': False, 'false': False, '0': False}
    feature_key = feature_map.get(action)
    if not feature_key:
        yield event.plain_result('❌ 不支持该设置项，可选：提示、追加提示')
        return
    if not value:
        yield event.plain_result(f'❌ 请指定「开」或「关」，如：群设置 {action} 开')
        return
    enabled = action_map.get(value)
    if enabled is None:
        yield event.plain_result('❌ 请用「开」或「关」进行设置')
        return
    await plugin._set_group_feature_config(group_id, feature_key, enabled)
    if plugin.monitor:
        asyncio.ensure_future(plugin.monitor.record_command('群设置', True))
    feature_names = {'daily_prompt_skip': '首次提示后不再提示', 'append_notice': '追加提示'}
    state_word = '开启' if enabled else '关闭'
    yield event.plain_result(f'✅ 本群【{feature_names[feature_key]}】已{state_word}')


async def full_adapt_enable(plugin, event: AstrMessageEvent, nickname: str = ''):
    """开启本群的全量消息适配 — @昵称模式（仅管理员本人）。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 全量适配仅限管理员本人设置')
        return
    if not plugin._is_group_message(event):
        yield event.plain_result('⚠️ 此指令仅支持在群聊中使用')
        return
    group_id = plugin._get_group_id(event)
    nickname = (nickname or '').strip()
    plugin._set_full_adapt(group_id, True, nickname if nickname else None, mode='nickname')
    eff_nick = nickname or plugin._get_bot_nickname(event, plugin._get_full_adapt(group_id)) or '自动识别'
    yield event.plain_result(
        f'✅ 已开启全量适配（@昵称模式），当前昵称：{eff_nick}\n'
        f'需机器人已开启「获取群内全部消息」权限，之后发送「@{eff_nick} 指令」即可触发。'
    )


async def full_adapt_enable_direct(plugin, event: AstrMessageEvent):
    """开启本群的全量消息适配 — 直接匹配模式（仅管理员本人）。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 全量适配仅限管理员本人设置')
        return
    if not plugin._is_group_message(event):
        yield event.plain_result('⚠️ 此指令仅支持在群聊中使用')
        return
    group_id = plugin._get_group_id(event)
    plugin._set_full_adapt(group_id, True, mode='direct')
    yield event.plain_result(
        '✅ 已开启全量适配（直接匹配模式）\n'
        '需机器人已开启「获取群内全部消息」权限，之后直接发指令名（如「今日总结」）即可触发。'
    )


async def full_adapt_disable(plugin, event: AstrMessageEvent):
    """关闭本群的全量消息适配（仅管理员本人）。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 全量适配仅限管理员本人设置')
        return
    if not plugin._is_group_message(event):
        yield event.plain_result('⚠️ 此指令仅支持在群聊中使用')
        return
    group_id = plugin._get_group_id(event)
    plugin._set_full_adapt(group_id, False)
    yield event.plain_result('✅ 已关闭全量适配')
