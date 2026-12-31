"""管理指令逻辑：维护模式、违规封禁/解封、后端连接测试（仅 manual 外部后端）。"""
import asyncio
import time
import logging
from astrbot.api.event import AstrMessageEvent
import aiohttp

logger = logging.getLogger("astrbot")


async def maintenance_cmd(plugin, event: AstrMessageEvent, action: str = ''):
    """设置或取消维护模式（仅管理员本人）。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 此功能仅限管理员本人使用')
        return
    if not action:
        yield event.plain_result('❌ 请输入维护公告内容，或用「维护 取消」关闭\n示例：维护 服务升级中，预计 30 分钟恢复')
        return
    if action in ('取消', '关闭', '关', 'off'):
        await plugin._set_maintenance(False)
        yield event.plain_result('✅ 维护模式已关闭')
        return
    msg = (event.message_str or '').strip()
    for prefix in ('/维护', '维护'):
        if msg.startswith(prefix):
            full_content = msg[len(prefix):].strip()
            if full_content and full_content not in ('取消', '关闭', '关', 'off'):
                action = full_content
            break
    await plugin._set_maintenance(True, action)
    yield event.plain_result(f'✅ 维护模式已开启，公告内容：{action}')


async def violation_ban_cmd(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """管理员封禁 用户+指令（12小时）。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 此功能仅限管理员本人使用')
        return
    if not arg1 or not arg2:
        yield event.plain_result('❌ 用法：ow违禁封禁 用户ID 指令名（封禁 12 小时）')
        return
    ban_key = plugin._violation_ban_key(str(arg1), str(arg2))
    bans = plugin._load_violation_bans()
    bans[ban_key] = int(time.time())
    plugin._save_violation_bans(bans)
    logger.warning(f'[ViolationBan] 管理员封禁 {ban_key}（12小时）')
    yield event.plain_result(f'⛔ 已封禁该用户的【{arg2}】指令（12 小时）。')


async def violation_unban_cmd(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """管理员解除 用户+指令 封禁。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 此功能仅限管理员本人使用')
        return
    if not arg1 or not arg2:
        yield event.plain_result('❌ 用法：ow违禁解封 用户ID 指令名')
        return
    ban_key = plugin._violation_ban_key(str(arg1), str(arg2))
    bans = plugin._load_violation_bans()
    if ban_key in bans:
        bans.pop(ban_key)
        plugin._save_violation_bans(bans)
        logger.info(f'[ViolationBan] 解封 {ban_key}')
        yield event.plain_result(f'✅ 已解封该用户的【{arg2}】指令。')
    else:
        yield event.plain_result(f'ℹ️ 该用户的【{arg2}】指令当前未被封禁。')


async def connection_test_cmd(plugin, event: AstrMessageEvent):
    """测试 Overstats 后端连接（仅管理员本人可用），只回精简中文状态。"""
    if not plugin._is_plugin_admin(event):
        yield event.plain_result('⚠️ 此功能仅限管理员本人使用')
        return
    health_url = plugin.base_url.rstrip('/')
    for suffix in ('/api/v2', '/api/v1', '/api'):
        if health_url.endswith(suffix):
            health_url = health_url[:-len(suffix)]
            break
    health_url += '/healthz'
    try:
        session = await plugin._get_http_session()
        async with session.get(health_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            body = await resp.text()
            if resp.status == 200:
                ok_flag = True
                try:
                    data = await resp.json(content_type=None)
                    if isinstance(data, dict) and data.get('ok') is False:
                        ok_flag = False
                except Exception:
                    pass
                if ok_flag:
                    if plugin.monitor:
                        asyncio.ensure_future(plugin.monitor.record_command('ow连接测试', True))
                    yield event.plain_result('✅ 后端服务连接正常，可以正常查询。')
                else:
                    if plugin.monitor:
                        asyncio.ensure_future(plugin.monitor.record_command('ow连接测试', False))
                    yield event.plain_result('⚠️ 后端服务可达，但健康状态异常，请检查后端日志。')
            else:
                logger.warning(f'[Overstats] 连接测试非 200: status={resp.status} body={body[:200]}')
                if plugin.monitor:
                    asyncio.ensure_future(plugin.monitor.record_command('ow连接测试', False))
                yield event.plain_result('⚠️ 后端服务响应异常，请检查后端运行状态。')
    except aiohttp.ClientConnectorError:
        if plugin.monitor:
            asyncio.ensure_future(plugin.monitor.record_command('ow连接测试', False))
        yield event.plain_result('❌ 无法连接后端服务，请确认后端已启动且地址配置正确。')
    except asyncio.TimeoutError:
        if plugin.monitor:
            asyncio.ensure_future(plugin.monitor.record_command('ow连接测试', False))
        yield event.plain_result('❌ 连接后端超时，请检查网络或服务负载。')
    except Exception as e:
        logger.warning(f'[Overstats] 连接测试失败: {type(e).__name__}: {e}')
        if plugin.monitor:
            asyncio.ensure_future(plugin.monitor.record_command('ow连接测试', False))
        yield event.plain_result('❌ 连接测试失败，请检查地址配置或网络。')
