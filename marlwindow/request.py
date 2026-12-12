import json
from urllib.parse import parse_qs, urlsplit

from marlwindow.errors import Problem


def route(target):
    parsed = urlsplit(target)
    return parsed.path, parse_qs(parsed.query)


def integer(value, lo, hi):
    if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 12:
        result = int(value)
        if lo <= result <= hi:
            return result
    raise Problem(400, 'invalid_integer', '整数不在允许范围内')


def payload(handler):
    length = integer(handler.headers.get('Content-Length'), 1, 4096)
    if handler.headers.get_content_type() != 'application/json':
        raise Problem(415, 'content_type', '该操作只接受 JSON')
    try:
        body = json.loads(handler.rfile.read(length))
    except (UnicodeError, ValueError) as exc:
        raise Problem(400, 'invalid_json', 'JSON 格式无效') from exc
    if not isinstance(body, dict):
        raise Problem(400, 'invalid_json', 'JSON 正文应为对象')
    return body


def payload_optional(handler):
    """换源入口允许空正文（路径可由查询参数或字段别名给出）。"""
    length = handler.headers.get('Content-Length')
    if length is None or length == '0':
        return {}
    return payload(handler)
