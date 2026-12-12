from marlwindow.control import change
from marlwindow.delivery import send_page
from marlwindow.errors import Problem
from marlwindow.request import integer, payload, route
from marlwindow.response import json_response, respond
from marlwindow.static import asset
from marlwindow.warmup import MAX_BATCH


def _warmup_number(value):
    if type(value) is not int or not 0 <= value <= 999999999:
        raise Problem(400, 'invalid_warmup', '预热目标的页号无效')
    return value


def warmup_submit(service, body):
    if body.keys() != {'pages'} or not isinstance(body['pages'], list) \
            or not 1 <= len(body['pages']) <= MAX_BATCH:
        raise Problem(400, 'invalid_warmup', '预热正文需包含 1 至 64 个页目标')
    targets = []
    for item in body['pages']:
        if not isinstance(item, dict) or item.keys() != {'shelf', 'page'}:
            raise Problem(400, 'invalid_warmup', '每个预热目标只接受 shelf 与 page')
        targets.append({'shelf': item['shelf'], 'page': _warmup_number(item['page'])})
    return service.warmup.submit(targets)


def serve_route(handler):
    root, query = route(handler.path)
    service = handler.server.service
    parts = root.split('/')
    if handler.command == 'GET':
        if root in ('/api/state', '/api/events', '/api/shelves'):
            if root == '/api/state':
                result = service.snapshot()
            elif root == '/api/events':
                result = service.readlog.status(integer(query.get('limit', ['40'])[0], 1, 256))
            else:
                result = service.archive.list()
            json_response(handler, result)
            return
        if len(parts) == 4 and parts[1:3] == ['api', 'shelves']:
            shelf = service.archive.shelf(parts[3])
            json_response(handler, {'name': shelf.name, 'extent': shelf.extent,
                                    'pages': [page.public() for page in shelf.pages.values()]})
            return
        if len(parts) == 5 and parts[1:3] == ['api', 'pages']:
            page = integer(parts[4], 0, 999999999)
            send_page(handler, service.restore(parts[3], page, handler.headers.get('Range')))
            return
        if len(parts) == 4 and parts[1:3] == ['api', 'warmup']:
            json_response(handler, service.warmup.job(integer(parts[3], 1, 999999999)))
            return
        result = asset(root)
        if result:
            body, mime = result
            respond(handler, 200, body, mime)
            return
    if handler.command == 'POST':
        if root in ('/api/profile/publish', '/api/profile/restore'):
            json_response(handler, change(service, parts[-1], payload(handler)))
            return
        if root == '/api/warmup':
            json_response(handler, warmup_submit(service, payload(handler)))
            return
        if len(parts) == 5 and parts[1:3] == ['api', 'warmup'] and parts[4] == 'cancel':
            body = payload(handler)
            if body.keys() != {'id'} or type(body['id']) is not int:
                raise Problem(400, 'invalid_warmup', '取消预热只需作业编号')
            json_response(handler, service.warmup.cancel(body['id']))
            return
    raise Problem(404, 'unknown_route', '没有该操作')
