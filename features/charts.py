"""强度 / 云图 / 威能 / 英雄 Pick / 段位分布 类指令逻辑。"""
import logging
from astrbot.api.event import AstrMessageEvent

logger = logging.getLogger("astrbot")


async def quick_strength(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """评估玩家快速模式下的强度指数（可选对局数 3-12）。"""
    positional, _kw = plugin._extract_keywords([arg1, arg2])
    bnet_id = None
    limit = None
    for arg in positional:
        if arg.isdigit():
            limit = int(arg)
        else:
            bnet_id = arg
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '快速强度')
    if _gate:
        yield _gate
        return
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在计算 {target_id} 的快速强度指数…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'bnet_id': target_id, 'include_previous_season': True}
    if limit is not None:
        payload['limit'] = max(3, min(12, limit))
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-quick-strength/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '快速强度'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取快速强度失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='快速强度', error_code=err_code)


async def competitive_strength(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """评估玩家竞技天梯模式下的强度指数（可选对局数 3-12）。"""
    positional, _kw = plugin._extract_keywords([arg1, arg2])
    bnet_id = None
    limit = None
    for arg in positional:
        if arg.isdigit():
            limit = int(arg)
        else:
            bnet_id = arg
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '竞技强度')
    if _gate:
        yield _gate
        return
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在计算 {target_id} 的竞技强度指数…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'bnet_id': target_id, 'include_previous_season': True}
    if limit is not None:
        payload['limit'] = max(3, min(12, limit))
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-competitive-strength/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '竞技强度'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取竞技强度失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='竞技强度', error_code=err_code)


async def quick_hero_treemap(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """获取快速模式英雄使用率矩形树图（可选赛季）。"""
    bnet_id, season = plugin._parse_treemap_args(arg1, arg2)
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '快速英雄云图')
    if _gate:
        yield _gate
        return
    season_hint = f'（第 {season} 赛季）' if season else ''
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在生成 {target_id} 的快速英雄云图{season_hint}…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'bnet_id': target_id, 'mode': 'quick', 'include_previous_season': True}
    if season:
        payload['season'] = str(season)
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-hero-treemap/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '快速英雄云图'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取快速英雄云图失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='快速英雄云图', error_code=err_code)


async def competitive_hero_treemap(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """获取竞技模式英雄使用率矩形树图（可选赛季）。"""
    bnet_id, season = plugin._parse_treemap_args(arg1, arg2)
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '竞技英雄云图')
    if _gate:
        yield _gate
        return
    season_hint = f'（第 {season} 赛季）' if season else ''
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在生成 {target_id} 的竞技英雄云图{season_hint}…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'bnet_id': target_id, 'mode': 'competitive', 'include_previous_season': True}
    if season:
        payload['season'] = str(season)
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-hero-treemap/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '竞技英雄云图'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取竞技英雄云图失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='竞技英雄云图', error_code=err_code)


async def ow_hero_perk(plugin, event: AstrMessageEvent, hero_name: str = ''):
    """提取指定英雄的核心威能、机制数据图。"""
    if not hero_name:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, '❌ 请输入英雄名称\n示例：威能 猎空')
        return
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询【{hero_name}】的威能数据…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/ow-hero-perk/image', {'hero': hero_name})
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '威能'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取威能数据失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='威能', error_code=err_code)


async def ow_hero_pick(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = '', arg3: str = ''):
    """读取指定英雄在当前天梯的选取率走势图（可选模式/段位）。"""
    positional, kw = plugin._extract_keywords([arg1, arg2, arg3])
    hero_name = positional[0] if positional else ''
    if not hero_name:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, '❌ 请输入英雄名称\n示例：ow英雄 安娜 快速 大师')
        return
    mode_label = '快速' if kw.get('game_mode') == 'quick' else '竞技'
    mmr_label = plugin._mmr_label(kw.get('mmr', 'all'))
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询【{hero_name}】的{mode_label}选取率走势（{mmr_label}）…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'view': 'history', 'game_mode': kw.get('game_mode', 'competitive'), 'mmr': kw.get('mmr', 'all'), 'hero': hero_name}
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/ow-hero-pick-rate/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, 'ow英雄'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取英雄选取率失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='ow英雄', error_code=err_code)


async def get_rank_distribution(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """获取全英雄数据排行（可选模式/段位）。"""
    _positional, kw = plugin._extract_keywords([arg1, arg2])
    game_mode = kw.get('game_mode', 'competitive')
    mmr_label = plugin._mmr_label(kw.get('mmr', 'all'))
    mode_label = '快速' if game_mode == 'quick' else '竞技'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在获取{mode_label}全英雄数据排行（{mmr_label}）…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'view': 'ranking', 'game_mode': game_mode, 'mmr': kw.get('mmr', 'all')}
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/ow-hero-pick-rate/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '获取段位分布'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取数据排行失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='获取段位分布', error_code=err_code)
