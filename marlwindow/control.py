from time import monotonic

from marlwindow.errors import Problem
from marlwindow.settings import Settings


def change(service, action, body):
    if action == 'publish' and body.keys() == {'expected', 'profile'}:
        result = service.gate.change(body['expected'], settings=Settings.parse(body['profile']))
    elif action == 'restore' and body.keys() == {'expected', 'target'}:
        result = service.gate.change(body['expected'], target=body['target'])
    else:
        raise Problem(400, 'invalid_change', '变更条件或正文无效')
    service.readlog.append('activation', edition=result['edition'], outcome=action)
    return result


# 换源请求中备用介质目录可使用的字段名，便于不同值守脚本提交。
SOURCE_PATH_KEYS = ('path', 'source_path', 'archive_path', 'root', 'archive',
                    'source', 'medium', 'directory', 'dir')
SOURCE_EXPECTED_KEYS = ('expected_generation', 'expected_source_generation', 'expected')


def _parse_switch_body(body):
    if not isinstance(body, dict):
        raise Problem(400, 'invalid_source_request', '换源正文应为 JSON 对象')
    path = None
    for key in SOURCE_PATH_KEYS:
        value = body.get(key)
        if isinstance(value, str) and value.strip():
            path = value
            break
    if path is None:
        raise Problem(400, 'invalid_source_request',
                      '需要在 JSON 正文中提供备用介质目录 path')
    expected = None
    for key in SOURCE_EXPECTED_KEYS:
        value = body.get(key)
        if value is not None:
            if type(value) is not int or isinstance(value, bool):
                raise Problem(400, 'invalid_source_request', 'expected_generation 必须是整数')
            expected = value
            break
    shelf = body.get('shelf') or body.get('volume') or body.get('name')
    if shelf is not None and not isinstance(shelf, str):
        raise Problem(400, 'invalid_source_request', 'shelf 必须是卷名字符串')
    return path, expected, shelf


def change_source(service, shelf, body):
    path, expected, body_shelf = _parse_switch_body(body)
    if shelf is None:
        shelf = body_shelf
    if not isinstance(shelf, str) or not shelf:
        raise Problem(400, 'invalid_source_request', '需要指定要接续的卷名')
    started = monotonic()
    try:
        result = service.sources.switch(shelf, path, expected_generation=expected)
    except Problem as exc:
        service.readlog.append('source_switch', shelf=shelf, outcome=exc.code,
                               requested_path=path, elapsed_ms=round((monotonic() - started) * 1000, 2))
        raise
    evicted = service.resident.evict_shelf(shelf)
    source = result['source']
    service.readlog.append('source_switch', shelf=shelf, outcome='switched',
                           generation=result['generation'], source_id=source['source_id'],
                           medium_id=source['medium_id'], root=source['root'],
                           manifest_sha256=source['manifest_sha256'],
                           pack_sha256=source['pack']['sha256'],
                           verified_pages=source['verified_pages'],
                           resident_evicted=evicted,
                           elapsed_ms=round((monotonic() - started) * 1000, 2))
    return result
