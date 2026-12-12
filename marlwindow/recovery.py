"""稀疏恢复规划：按绝对逻辑区间切分空洞、坏页、授权与可落盘正文。

规划结果不做填零、不做紧凑拼接：请求区间内每个逻辑地址只会出现在四类
清单之一（已交付段、空洞、未核验、未授权）。空洞没有字节，也不产生正文；
已交付段同时携带绝对地址、页身份与正文摘要，可逐段独立核对。
"""
import base64
import hashlib
import json

from marlwindow.errors import Problem

SEGMENT_KEYS = ('start', 'end', 'token', 'data_b64', 'sha256', 'page', 'page_sha256')


def require_int(value, name):
    if type(value) is not int or isinstance(value, bool):
        raise Problem(400, 'invalid_recovery_request', f'{name} 必须是整数')
    return value


def parse_request(body):
    if not isinstance(body, dict) or body.keys() != {'shelf_interval', 'authorize'}:
        raise Problem(400, 'invalid_recovery_request',
                      '恢复请求只能包含 shelf_interval 与 authorize 两个字段')
    interval = body['shelf_interval']
    if not isinstance(interval, dict) or interval.keys() != {'start', 'end'}:
        raise Problem(400, 'invalid_recovery_request', 'shelf_interval 需为含 start、end 的对象')
    start = require_int(interval['start'], 'interval.start')
    end = require_int(interval['end'], 'interval.end')
    if start < 0 or end <= start:
        raise Problem(400, 'invalid_recovery_request', '恢复区间必须是非空的非负绝对地址区间')
    authorize = body['authorize']
    if not isinstance(authorize, list) or not authorize:
        raise Problem(400, 'invalid_recovery_request', 'authorize 必须是非空的目标授权列表')
    permits = []
    for item in authorize:
        if not isinstance(item, dict) or item.keys() != {'start', 'end', 'token'}:
            raise Problem(400, 'invalid_recovery_request',
                          '每条授权需包含 start、end 和 token')
        lo = require_int(item['start'], 'authorize.start')
        hi = require_int(item['end'], 'authorize.end')
        token = item['token']
        if type(token) is not str or not 1 <= len(token) <= 128 or any(
                ord(ch) < 0x20 or ord(ch) == 0x7f for ch in token):
            raise Problem(400, 'invalid_recovery_request',
                          '授权令牌必须是 1..128 字符的可见字符串')
        if lo < 0 or hi <= lo:
            raise Problem(400, 'invalid_recovery_request',
                          '授权范围必须是非空的非负绝对地址区间')
        permits.append((lo, hi, token))
    return start, end, permits


def merge_spans(spans):
    """合并相交或相邻的同语义区间。"""
    merged = []
    for lo, hi in sorted(spans):
        if merged and lo <= merged[-1][1]:
            if hi > merged[-1][1]:
                merged[-1] = (merged[-1][0], hi)
        else:
            merged.append((lo, hi))
    return merged


def clip_spans(spans, lo, hi):
    return merge_spans([(max(a, lo), min(b, hi)) for a, b in spans
                        if max(a, lo) < min(b, hi)])


def subtract_spans(lo, hi, covered):
    """返回 [lo, hi) 中未被 covered 覆盖的部分。"""
    pieces = []
    cursor = lo
    for a, b in merge_spans(covered):
        if a >= hi:
            break
        if a > cursor:
            pieces.append((cursor, min(a, hi)))
        cursor = max(cursor, b)
        if cursor >= hi:
            break
    if cursor < hi:
        pieces.append((cursor, hi))
    return pieces


def page_spans(shelf):
    return sorted((page.logical, page.logical + page.size) for page in shelf.pages.values())


def gap_spans(shelf, lo, hi):
    """清单层面的介质空洞：卷里没有任何页承载的地址。"""
    holes = []
    cursor = lo
    for a, b in page_spans(shelf):
        if a >= hi:
            break
        if a > cursor:
            holes.append((cursor, min(a, hi)))
        cursor = max(cursor, b)
        if cursor >= hi:
            break
    if cursor < hi:
        holes.append((cursor, hi))
    return [span for span in holes if span[0] < span[1]]


def plan_recovery(service, shelf_name, body):
    start, end, permits = parse_request(body)
    shelf = service.archive.shelf(shelf_name)
    if end > shelf.extent:
        raise Problem(400, 'invalid_recovery_request', '恢复区间越过卷的逻辑范围')
    request_id = service.readlog.begin()

    clipped_permits = []
    for lo, hi, token in permits:
        clipped_permits.extend((a, b, token) for a, b in clip_spans([(lo, hi)], start, end))

    segments = []
    unverified = []
    for page in sorted(shelf.pages.values(), key=lambda item: item.logical):
        lo = max(start, page.logical)
        hi = min(end, page.logical + page.size)
        if lo >= hi:
            continue
        try:
            data, _, _ = service.load_verified(shelf_name, page, request_id)
        except Problem as exc:
            if exc.code in ('unverified_page', 'media_unavailable'):
                unverified.append((lo, hi))
                continue
            raise
        base = page.logical
        for permit_lo, permit_hi, token in clipped_permits:
            seg_lo, seg_hi = max(lo, permit_lo), min(hi, permit_hi)
            if seg_lo >= seg_hi:
                continue
            payload = data[seg_lo - base:seg_hi - base]
            segments.append({
                'start': seg_lo,
                'end': seg_hi,
                'token': token,
                'data_b64': base64.b64encode(payload).decode('ascii'),
                'sha256': hashlib.sha256(payload).hexdigest(),
                'page': page.number,
                'page_sha256': page.sha256,
            })

    segments = _dedupe_segments(segments)
    holes = gap_spans(shelf, start, end)
    unverified = clip_spans(unverified, start, end)
    authorized = clip_spans([(a, b) for a, b, _ in clipped_permits], start, end)
    # 分类优先级：空洞 > 未核验 > 已授权；剩下的已存在且已核验地址才是未授权。
    unauthorized = subtract_spans(start, end, holes + unverified + authorized)

    order = {
        'order_id': request_id,
        'shelf': shelf_name,
        'shelf_interval': {'start': start, 'end': end},
        'authorize': [{'start': a, 'end': b, 'token': token}
                      for a, b, token in clipped_permits],
        'segments': segments,
        'holes': [{'start': a, 'end': b} for a, b in holes],
        'unverified': [{'start': a, 'end': b} for a, b in unverified],
        'unauthorized': [{'start': a, 'end': b} for a, b in unauthorized],
    }
    order['digest'] = order_digest(order)
    service.readlog.append('recovery', request=request_id, shelf=shelf_name, outcome='planned',
                           segments=len(segments), holes=len(holes),
                           unverified=len(unverified), unauthorized=len(unauthorized))
    return request_id, order


def _dedupe_segments(segments):
    unique = {}
    for item in segments:
        key = (item['start'], item['end'], item['token'])
        previous = unique.get(key)
        if previous is not None and previous['sha256'] != item['sha256']:
            raise Problem(500, 'internal_error', '同一授权段产生了不一致正文')
        unique[key] = item
    return [unique[key] for key in sorted(unique)]


def order_digest(order):
    """对不含 digest 的恢复单做规范序列化后取 SHA-256，供客户端独立核对。"""
    canonical = {
        'order_id': order['order_id'],
        'shelf': order['shelf'],
        'shelf_interval': order['shelf_interval'],
        'authorize': order['authorize'],
        'segments': [{key: item[key] for key in SEGMENT_KEYS} for item in order['segments']],
        'holes': order['holes'],
        'unverified': order['unverified'],
        'unauthorized': order['unauthorized'],
    }
    raw = json.dumps(canonical, ensure_ascii=False, separators=(',', ':'),
                     sort_keys=True).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()
