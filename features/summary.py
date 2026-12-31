"""战绩总结类指令逻辑：今日 / 昨日 / 周度总结。"""
import logging
from astrbot.api.event import AstrMessageEvent

logger = logging.getLogger("astrbot")


async def dashen_today(plugin, event: AstrMessageEvent, bnet_id: str = ''):
    """生成过去 24 小时内的对局大数据总结卡片。"""
    CMD = '今日总结'
    banned, ban_remain = await plugin._check_violation_ban(event, CMD)
    if banned:
        yield event.plain_result(plugin._VIOLATION_BAN_MSG.format(command=CMD, remain=plugin._violation_ban_remain_str(ban_remain)))
        return
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '今日总结')
    if _gate:
        yield _gate
        return
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在生成 {target_id} 的今日总结…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        async with plugin._summary_semaphore:
            img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-summary/today/image', {'bnet_id': target_id})
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '今日总结'):
                yield r
            return
        details = error_data.get('details') if isinstance(error_data, dict) else None
        scope = details.get('scope') if isinstance(details, dict) else ''
        is_empty_today = (
            isinstance(error_data, dict)
            and error_data.get('error') == 'summary_empty'
            and scope in ('', 'today')
        )
        if is_empty_today:
            yield event.plain_result(f'ℹ️ {target_id} 近 24 小时无对局，为你改查昨日总结…')
            async with plugin._summary_semaphore:
                img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-summary/yesterday/image', {'bnet_id': target_id})
            if img_bytes:
                success = True
                async for r in plugin._send_image_result(event, img_bytes, '今日总结'):
                    yield r
            elif isinstance(error_data, dict) and error_data.get('error') == 'summary_empty':
                yield plugin._plain_error_result(event, f'❌ {target_id} 近 24 小时及昨日均无对局记录。')
            else:
                yield plugin._fetch_error_result(event, error_data, err_code, '获取昨日总结失败，请稍后重试。')
        elif isinstance(error_data, dict) and error_data.get('error') == 'summary_empty':
            yield plugin._plain_error_result(event, f'❌ {target_id} 近 24 小时内没有对局记录。')
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取今日总结失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='今日总结', error_code=err_code)


async def dashen_yesterday(plugin, event: AstrMessageEvent, bnet_id: str = '', _skip_status_prompt: bool = False):
    """统计并生成昨日战绩数据卡片。"""
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '昨日总结')
    if _gate:
        yield _gate
        return
    prompt_token = None
    _maintenance_stop = False
    if _skip_status_prompt:
        status_text = None
    else:
        status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
            event, f'⏳ 正在生成 {target_id} 的昨日总结…'
        )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        async with plugin._summary_semaphore:
            img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-summary/yesterday/image', {'bnet_id': target_id})
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '昨日总结'):
                yield r
        elif isinstance(error_data, dict) and error_data.get('error') == 'summary_empty':
            yield plugin._plain_error_result(event, f'❌ {target_id} 昨日没有对局记录。')
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取昨日总结失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='昨日总结', error_code=err_code)


async def dashen_week(plugin, event: AstrMessageEvent, bnet_id: str = ''):
    """统计本周战绩大数据总结，耗时较长。"""
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '周度总结')
    if _gate:
        yield _gate
        return
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在生成 {target_id} 的本周总结（数据较多，请耐心等候）…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        # 与今日/昨日总结共用同一信号量，对齐后端 SUMMARY_SEMAPHORE（默认 2）
        async with plugin._summary_semaphore:
            img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-summary/week/image', {'bnet_id': target_id}, timeout=900)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '周度总结'):
                yield r
        elif isinstance(error_data, dict) and error_data.get('error') == 'summary_empty':
            yield plugin._plain_error_result(event, f'❌ {target_id} 过去 7 天内没有对局记录。')
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取周度总结失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='周度总结', error_code=err_code)
