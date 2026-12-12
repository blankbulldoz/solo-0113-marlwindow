"""稀疏恢复客户端：独立核对恢复单，再把授权段按绝对地址落盘。

核对不依赖服务自报：重算恢复单摘要、逐段校验正文 SHA-256、检查四类清单
恰好覆盖请求区间且互不重叠。落盘只写已授权且已核验的段，空洞、未核验和
未授权地址保持目标文件原字节；不做填零或紧凑拼接。
"""
import base64
import binascii
import hashlib
import json

from marlwindow.recovery import order_digest

DIGEST = set('0123456789abcdef')


def _is_span(item):
    return isinstance(item, dict) and item.keys() == {'start', 'end'} \
        and type(item['start']) is int and type(item['end']) is int \
        and item['start'] < item['end']


def verify_order(order, *, expected_shelf, expected_interval, expected_token):
    """独立核验恢复单，返回段字节列表 [(start, end, token, bytes), ...]。"""
    if not isinstance(order, dict):
        raise ValueError('恢复单不是 JSON 对象')
    if order.get('shelf') != expected_shelf:
        raise ValueError('恢复单卷名与请求不一致')
    if order.get('shelf_interval') != expected_interval:
        raise ValueError('恢复单绝对区间与请求不一致')
    digest = order.get('digest')
    if not isinstance(digest, str) or len(digest) != 64 or \
            any(ch not in DIGEST for ch in digest):
        raise ValueError('恢复单摘要格式无效')
    if order_digest(order) != digest:
        raise ValueError('恢复单摘要不匹配，恢复单不能作为写入依据')
    if type(order.get('order_id')) is not int:
        raise ValueError('恢复单号无效')

    permits = order.get('authorize')
    if not isinstance(permits, list) or not all(
            isinstance(item, dict) and item.keys() == {'start', 'end', 'token'}
            and type(item['start']) is int and type(item['end']) is int
            and isinstance(item['token'], str) for item in permits) or not any(
            item.get('token') == expected_token for item in permits):
        raise ValueError('本次目标授权令牌未出现在恢复单中')

    lo, hi = expected_interval['start'], expected_interval['end']
    segments = []
    covered = []
    for item in order.get('segments', []):
        if not isinstance(item, dict) or set(item) != {
                'start', 'end', 'token', 'data_b64', 'sha256', 'page', 'page_sha256'}:
            raise ValueError('恢复段字段不完整')
        start, end = item['start'], item['end']
        if type(start) is not int or type(end) is not int or not lo <= start < end <= hi:
            raise ValueError('恢复段越出请求区间')
        if not isinstance(item['token'], str) or not item['token']:
            raise ValueError('恢复段缺少授权令牌')
        if not isinstance(item['sha256'], str) or len(item['sha256']) != 64 or \
                any(ch not in DIGEST for ch in item['sha256']):
            raise ValueError('段摘要格式无效')
        try:
            data = base64.b64decode(item['data_b64'], validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ValueError('段正文不是合法 base64') from exc
        if len(data) != end - start:
            raise ValueError('段正文长度与绝对地址不一致（禁止紧凑拼接）')
        if hashlib.sha256(data).hexdigest() != item['sha256']:
            raise ValueError('段正文摘要不匹配，拒绝落盘')
        covered.append((start, end))
        # 只把本次目标授权名下的段交给调用方落盘；其他令牌的段仅参与整单核对。
        if item['token'] == expected_token:
            segments.append((start, end, item['token'], data))

    buckets = [order.get('holes', []), order.get('unverified', []),
               order.get('unauthorized', []), covered]
    spans = []
    for bucket in buckets:
        for item in bucket:
            if isinstance(item, tuple):
                spans.append((item[0], item[1]))
            else:
                if not _is_span(item):
                    raise ValueError('清单区间格式无效')
                spans.append((item['start'], item['end']))
    # 不同令牌可能授权同一地址，段与段因此相交；合并的是地址覆盖，不影响各自落盘边界。
    spans.sort()
    merged = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], b))
        else:
            merged.append((a, b))
    if merged != [(lo, hi)]:
        raise ValueError('四类清单未恰好完整覆盖请求区间（禁止填零或遗漏）')
    return segments


def apply_order(order, target, *, shelf, interval, token):
    """核验后只把授权段写到目标文件的绝对偏移，返回写入字节数。"""
    segments = verify_order(order, expected_shelf=shelf,
                            expected_interval=interval, expected_token=token)
    written = 0
    with open(target, 'r+b') as stream:
        for start, end, _, data in segments:
            stream.seek(start)
            stream.write(data)
            written += len(data)
        stream.flush()
    return written


def order_reference(order):
    """恢复单的独立引用凭据：单号加规范摘要，供目标授权台账留痕。"""
    return {'order_id': order['order_id'], 'digest': order['digest'],
            'shelf_interval': order['shelf_interval']}


def dumps(order):
    return json.dumps(order, ensure_ascii=False, sort_keys=True)
