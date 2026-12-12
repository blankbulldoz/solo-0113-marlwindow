from marlwindow.control import change, change_source
from marlwindow.delivery import send_page
from marlwindow.errors import Problem
from marlwindow.request import integer, payload, payload_optional, route
from marlwindow.response import json_response, respond
from marlwindow.static import asset

SOURCE_QUERY_KEYS = ('path', 'source_path', 'archive_path', 'root', 'archive',
                     'source', 'medium', 'directory', 'dir', 'shelf', 'volume', 'name')


def switch_body(handler, query):
    body = payload_optional(handler)
    if not isinstance(body, dict):
        body = {}
    for key in SOURCE_QUERY_KEYS:
        if key not in body and query.get(key):
            body[key] = query[key][0]
    return body


def serve_route(handler):
    root, query = route(handler.path)
    service = handler.server.service
    parts = root.split('/')
    if handler.command == 'GET':
        if root in ('/api/state', '/api/events', '/api/shelves', '/api/sources'):
            if root == '/api/state':
                result = service.snapshot()
            elif root == '/api/events':
                result = service.readlog.status(integer(query.get('limit', ['40'])[0], 1, 256))
            elif root == '/api/sources':
                result = service.sources.status()
            else:
                result = service.sources.list()
            json_response(handler, result)
            return
        if len(parts) == 4 and parts[1:3] == ['api', 'shelves']:
            json_response(handler, service.sources.shelf_view(parts[3]))
            return
        if len(parts) == 5 and parts[1:3] == ['api', 'shelves'] and parts[4] == 'source':
            json_response(handler, service.sources.shelf_view(parts[3])['source'])
            return
        if len(parts) == 5 and parts[1:3] == ['api', 'pages']:
            page = integer(parts[4], 0, 999999999)
            send_page(handler, service.restore(parts[3], page, handler.headers.get('Range')))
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
        if len(parts) == 5 and parts[1:3] == ['api', 'shelves'] and parts[4] == 'source':
            json_response(handler, change_source(service, parts[3], switch_body(handler, query)))
            return
        if root == '/api/source/switch':
            json_response(handler, change_source(service, None, switch_body(handler, query)))
            return
    raise Problem(404, 'unknown_route', '没有该操作')
