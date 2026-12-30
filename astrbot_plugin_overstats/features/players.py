"""玩家数据类指令逻辑：详情卡片 / 对局 / 锐评（单局 AI 锐评）/ 历史段位 / 同玩查询。"""
import asyncio
import base64
import logging
from astrbot.api.event import AstrMessageEvent
import aiohttp

logger = logging.getLogger("astrbot")


async def dashen_profile(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """查看玩家详情卡片（支持 快速/竞技 模式）。"""
    bnet_id, mode = plugin._parse_profile_args(arg1, arg2)
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '大神数据')
    if _gate:
        yield _gate
        return
    mode_cn = '竞技' if mode == 'competitive' else '快速'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在生成 {target_id} 的{mode_cn}生涯数据卡…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-profile/image', {'bnet_id': target_id, 'mode': mode})
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '大神数据'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取玩家数据失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='大神数据', error_code=err_code)


async def dashen_match(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = '', arg3: str = ''):
    """查看最近对局列表；带序号时直接出该场单局详情（可与英雄、快速/竞技模式叠加）。"""
    positional, kw = plugin._extract_keywords([arg1, arg2, arg3])
    mode = kw.get('game_mode', '')
    bnet_id = ''
    hero = ''
    index = None
    for item in positional:
        if item in plugin._DETAIL_IGNORED_FLAGS:
            continue
        if '#' in item or '＃' in item:
            bnet_id = item
        elif item.isdigit() and index is None:
            index = int(item)
        elif not hero:
            hero = item

    if index is not None:
        async for result in dashen_match_detail(plugin, event, str(index), hero, bnet_id, _mode=mode):
            yield result
        return
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '大神对局')
    if _gate:
        yield _gate
        return
    hero_ctx_key = plugin._match_hero_key(event)
    if not hero and not mode:
        plugin._forget_match_hero(hero_ctx_key)
    payload = {'bnet_id': target_id}
    hints = []
    if mode:
        payload['mode'] = mode
        hints.append('竞技' if mode == 'competitive' else '快速')
    if hero:
        payload['hero'] = hero
        hints.append(f'英雄：{hero}')
    hero_hint = f"（{'，'.join(hints)}）" if hints else ''
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询 {target_id} 的近期对局{hero_hint}…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-match/image', payload)
        if img_bytes:
            success = True
            if hero or mode:
                # 与后端 30 分钟对局上下文缓存同键对齐：后续发数字查单局沿用同一筛选
                plugin._remember_match_hero(hero_ctx_key, hero, mode)
            async for r in plugin._send_image_result(event, img_bytes, '大神对局'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取近期对局失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='大神对局', error_code=err_code)


async def dashen_match_detail(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = '', arg3: str = '', _mode: str = ''):
    """锐评+序号：固定开启 AI 锐评与全员详情图（可选英雄/快速·竞技筛选）。"""
    CMD = '锐评'
    banned, ban_remain = await plugin._check_violation_ban(event, CMD)
    if banned:
        yield event.plain_result(plugin._VIOLATION_BAN_MSG.format(command=CMD, remain=plugin._violation_ban_remain_str(ban_remain)))
        return
    positional, kw = plugin._extract_keywords([arg1, arg2, arg3])
    index = 0
    bnet_id = None
    hero = ''
    mode = _mode or kw.get('game_mode') or ''
    for arg in positional:
        if arg in plugin._DETAIL_IGNORED_FLAGS:
            continue
        if arg.isdigit():
            digit = int(arg)
            if digit > 20:
                yield plugin._plain_error_result(event, '❌ 序号请填写 1～20 之间的数字。')
                return
            index = max(0, digit - 1) if digit > 0 else 0
        elif '#' in arg or '＃' in arg:
            bnet_id = arg
        elif not hero:
            hero = arg
    if not bnet_id:
        user_id = event.get_sender_id()
        bnet_id = await plugin._get_user_bind_id(user_id)
    # 未显式指定时，沿用 5 分钟内「大神对局」记住的英雄/模式筛选
    ctx_key = plugin._match_hero_key(event)
    if not hero:
        hero = plugin._get_match_hero(ctx_key)
    if not mode:
        mode = plugin._get_match_mode(ctx_key)
    if mode not in ('quick', 'competitive'):
        mode = ''
    target_id = await plugin._get_bnet_id(event, bnet_id)
    if not target_id:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, plugin._bnet_err('锐评 1'))
        return
    # 固定开启 AI 锐评与全员详情，不提供关闭开关，不限次数
    analyze = True
    show_all_heroes = True

    hints = []
    if mode:
        hints.append('竞技' if mode == 'competitive' else '快速')
    if hero:
        hints.append(f'英雄：{hero}')
    scope_hint = f"（{'，'.join(hints)}）" if hints else ''
    base_prompt = f'⏳ 正在生成 {target_id} 第 {index + 1} 局的 AI 锐评与全员详情{scope_hint}…'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(event, base_prompt)
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    # 过滤参数（hero / mode）与 /dashen-match/image 保持一致，确保命中后端同一份对局列表缓存（序号对齐）
    payload = {
        'bnet_id': target_id,
        'index': index,
        'target_count': 20,
        'include_fight': True,
        'include_previous_season': True,
        'show_all_heroes': show_all_heroes,
        'analyze': analyze,
    }
    if hero:
        payload['hero'] = hero
    if mode:
        payload['mode'] = mode

    success = False
    err_code = ''
    try:
        resp_data, error_data, err_code = await plugin._post_backend_json('/dashen-match/detail/replies', payload, timeout=600)
        if not resp_data:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取 AI 锐评结果失败，请稍后重试。')
            return
        raw_list = resp_data.get('replies', []) if isinstance(resp_data, dict) else []
        if not raw_list:
            err_code = 'invalid_image'
            yield plugin._plain_error_result(event, '❌ 未获取到该单局的锐评数据。')
            return

        backend_root = plugin._resolve_backend_url().rstrip('/').removesuffix('/api/v2')
        session = None  # 仅在需要回源下载 URL 图片时懒加载；后端默认直接回 base64，无需建会话
        collected_images: list[bytes] = []
        text_notes: list[str] = []
        for u in raw_list:
            if isinstance(u, dict) and u.get('type') == 'text':
                note = str(u.get('data') or u.get('text') or '').strip()
                if note and len(note) <= 100 and 'http' not in note and '<' not in note:
                    text_notes.append(note)
                continue
            img_str = ''
            if isinstance(u, dict):
                if u.get('type') == 'image':
                    img_str = str(u.get('base64', '') or '').strip()
                if not img_str:
                    for key in ('url', 'image', 'src', 'path', 'file'):
                        if u.get(key):
                            img_str = str(u.get(key)).strip()
                            break
            else:
                img_str = str(u).strip()
            if not img_str:
                continue
            img_data = None
            try:
                if img_str.startswith('base64://'):
                    img_data = base64.b64decode(img_str.replace('base64://', ''), validate=False)
                elif img_str.startswith('data:image') and 'base64,' in img_str:
                    img_data = base64.b64decode(img_str.split('base64,', 1)[1], validate=False)
                elif len(img_str) > 100 and (not img_str.startswith('http')) and (not img_str.startswith('/')):
                    padding = len(img_str) % 4
                    padded = img_str + ('=' * (4 - padding) if padding else '')
                    try:
                        img_data = base64.b64decode(padded, validate=False)
                    except Exception:
                        img_data = None
                if not img_data:
                    if img_str.startswith('http'):
                        # 只允许回源到当前后端自身地址，避免跟随任意第三方 URL
                        if not img_str.startswith(backend_root + '/'):
                            logger.warning(f'跳过非后端来源的图片链接: {img_str[:80]}')
                            continue
                        full_img_url = img_str
                    else:
                        full_img_url = f'{backend_root}/{img_str.lstrip("/")}'
                    if session is None:
                        session = await plugin._get_http_session()
                    async with session.get(full_img_url, timeout=aiohttp.ClientTimeout(total=30)) as img_resp:
                        if img_resp.status == 200:
                            img_data = await img_resp.read()
            except Exception as e:
                logger.warning(f'解析单局详细图片失败: {type(e).__name__}: {e}')
                continue
            if img_data and plugin._is_valid_image_data(img_data):
                collected_images.append(bytes(img_data))
            elif img_data:
                logger.warning('单局详细返回的图片字节校验未通过，已跳过该张')

        for note in text_notes[:2]:
            yield event.plain_result(f'ℹ️ {note}')

        if collected_images:
            success = True
            async for r in plugin._send_multiple_images_result(event, collected_images, CMD):
                yield r
        else:
            err_code = 'invalid_image'
            yield plugin._plain_error_result(event, '❌ 图片数据异常，请稍后重试。')
    except Exception as e:
        err_code = 'internal_error'
        logger.error(f'处理单局详细异常：{type(e).__name__}: {e}')
        yield plugin._plain_error_result(event, '❌ 查询出现异常，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='锐评', error_code=err_code)


async def dashen_rank_history(plugin, event: AstrMessageEvent, arg1: str = '', arg2: str = ''):
    """追溯玩家的历史天梯段位记录（可选赛季范围）。"""
    positional, _kw = plugin._extract_keywords([arg1, arg2])
    bnet_id = None
    season_nums: list[int] = []
    for arg in positional:
        if arg.isdigit():
            season_nums.append(int(arg))
        else:
            bnet_id = arg
    target_id, _gate = await plugin._gate_bnet_id(event, bnet_id, '历史段位')
    if _gate:
        yield _gate
        return
    season_hint = ''
    if len(season_nums) == 1:
        season_hint = f'（第 {season_nums[0]} 赛季起）'
    elif len(season_nums) >= 2:
        season_hint = f'（第 {season_nums[0]}～{season_nums[1]} 赛季）'
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询 {target_id} 的历史段位{season_hint}…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'bnet_id': target_id}
    if len(season_nums) >= 1:
        payload['start_season'] = season_nums[0]
    if len(season_nums) >= 2:
        payload['end_season'] = season_nums[1]
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-rank-history/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '历史段位'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取历史段位失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='历史段位', error_code=err_code)


async def dashen_sameplay(plugin, event: AstrMessageEvent, p1: str = '', p2: str = ''):
    """深度分析两位玩家一同游玩开黑时的战绩与胜率。"""
    p1 = (p1 or '').strip()
    p2 = (p2 or '').strip()
    bound_id = await plugin._get_bnet_id(event) or ''
    if p1 and not p2:
        p2 = p1
        p1 = bound_id
    elif not p1:
        p1 = bound_id
    if not p1 or not p2:
        _gate = await plugin._maintenance_gate(event)
        if _gate:
            yield _gate
            return
        yield plugin._plain_error_result(event, '❌ 请填写两名玩家的战网 ID（也可先绑定自己的战网 ID）\n示例：同玩查询 昵称A#12345 昵称B#67890')
        return
    status_text, prompt_token, _maintenance_stop = await plugin._prepare_business_status_prompt(
        event, f'⏳ 正在查询 {p1} 与 {p2} 的同玩数据…'
    )
    if status_text:
        yield event.plain_result(status_text)
    if _maintenance_stop:
        return
    payload = {'player1_bnet_id': p1, 'player2_bnet_id': p2}
    success = False
    err_code = ''
    try:
        img_bytes, error_data, err_code = await plugin._fetch_image('/dashen-sameplay/image', payload)
        if img_bytes:
            success = True
            async for r in plugin._send_image_result(event, img_bytes, '同玩查询'):
                yield r
        else:
            yield plugin._fetch_error_result(event, error_data, err_code, '获取同玩数据失败，请稍后重试。')
    finally:
        await plugin._finalize_business_status_prompt(prompt_token, success, cmd_name='同玩查询', error_code=err_code)
