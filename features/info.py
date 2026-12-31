"""天梯排行与大盘图表类指令逻辑：banpick、省榜、绝活榜。"""
from astrbot.api.event import AstrMessageEvent


async def ban_pick_stats(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """获取全英雄数据排行（可选模式/段位）。"""
    _positional, kw = plugin._extract_keywords([arg1, arg2])
    game_mode = kw.get('game_mode', 'competitive')
    mmr_label = plugin._mmr_label(kw.get('mmr', 'all'))
    mode_label = '快速' if game_mode == 'quick' else '竞技'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在获取{mode_label}全英雄排行（{mmr_label}）…'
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
            async for r in plugin._send_image_result(event, img_bytes, 'banpick'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取英雄排行失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='banpick', error_code=err_code)


async def ow_rank_leaderboard(plugin, event: AstrMessageEvent, province: str = '', role: str = ''):
    """获取指定地区的大神天梯省榜（职责可用中文：重装/输出/支援/开放）。"""
    if not province or not role:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, '❌ 请输入省份和职责\n示例：省榜 北京 输出（职责可选：重装、输出、支援、开放）')
        return
    role_cn = plugin._role_label(role)
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询{province}【{role_cn}】天梯排行…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'province': province, 'role': role}
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-rank-leaderboard/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '省榜'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取省榜失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='省榜', error_code=err_code)


async def ow_hero_leaderboard(plugin, event: AstrMessageEvent, province: str = '', hero: str = '', arg3: str = ''):
    """获取指定地区特定英雄的大神专精绝活榜（可选开放队列模式）。"""
    _positional, kw = plugin._extract_keywords([province, hero, arg3])
    province = _positional[0] if len(_positional) >= 1 else province
    hero = _positional[1] if len(_positional) >= 2 else hero
    if not province or not hero:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, '❌ 请输入省份和英雄名称\n示例：绝活榜 北京 猎空（可附加「开放」查开放队列）')
        return
    mode = kw.get('lb_mode', 'preset')
    mode_label = '开放队列' if mode == 'open' else '预设职责'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询{province}【{hero}】绝活榜（{mode_label}）…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'province': province, 'hero': hero, 'mode': mode}
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-hero-leaderboard/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '绝活榜'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取绝活榜失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='绝活榜', error_code=err_code)
