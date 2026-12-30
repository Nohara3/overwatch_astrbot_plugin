"""英雄资料类指令逻辑：英雄百科（维基概览 / 问答）、英雄对比。"""
import logging
from astrbot.api.event import AstrMessageEvent

logger = logging.getLogger("astrbot")


async def ow_hero_wiki(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = '', arg3: str = ''):
    """英雄百科：只给英雄名出概览卡，追加问题则出问答卡。"""
    hero = (arg1 or '').strip()
    if not hero:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, '❌ 请输入英雄名称\n示例：ow百科 安娜（也可在后面追加问题）')
        return
    question = ' '.join(x for x in ((arg2 or '').strip(), (arg3 or '').strip()) if x)
    payload = {'hero': hero}
    if question:
        payload['question'] = question
    kind = '英雄问答' if question else '英雄百科'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在生成【{hero}】的{kind}…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/ow-hero-wiki/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, 'ow百科'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取英雄百科失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='ow百科', error_code=err_code)


async def ow_hero_compare(
    plugin, event: AstrMessageEvent,
    arg1: str = '', arg2: str = '', arg3: str = '', arg4: str = '', arg5: str = '',
):
    """英雄对比：比较两名玩家指定英雄（缺省则各自时长前三）的核心指标。"""
    positional, kw = plugin._extract_keywords([arg1, arg2, arg3, arg4, arg5])
    mode = kw.get('game_mode', 'quick')
    players: list[str] = []
    hero = ''
    season = None
    for item in positional:
        if item.isdigit() and season is None:
            season = int(item)
        elif ('#' in item or '＃' in item) and len(players) < 2:
            players.append(item)
        elif not hero:
            hero = item

    if len(players) == 1:
        bound_id = await plugin._get_bnet_id(event) or ''
        if bound_id:
            players = [bound_id, players[0]]

    if len(players) < 2:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(
            event,
            '❌ 请输入两名玩家的战网 ID\n示例：英雄对比 昵称A#1234 昵称B#5678 安娜（只填一人时与自己绑定的账号对比）',
        )
        return

    payload = {'player1': players[0], 'player2': players[1], 'mode': mode}
    if hero:
        payload['hero'] = hero
    if season is not None:
        payload['season'] = season

    mode_label = '快速' if mode == 'quick' else '竞技'
    detail = f'【{hero}】' if hero else '英雄'
    extra_hint = f'（第 {season} 赛季）' if season is not None else ''
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在对比两位玩家的{detail}{mode_label}数据{extra_hint}…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-hero-compare/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '英雄对比'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取英雄对比失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='英雄对比', error_code=err_code)
