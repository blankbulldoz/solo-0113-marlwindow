from marlwindow.control import change
from marlwindow.delivery import send_page
from marlwindow.errors import Problem
from marlwindow.request import integer, payload, route
from marlwindow.response import json_response, respond
from marlwindow.static import asset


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
        result = asset(root)
        if result:
            body, mime = result
            respond(handler, 200, body, mime)
            return
    if handler.command == 'POST':
        if root in ('/api/profile/publish', '/api/profile/restore'):
            json_response(handler, change(service, parts[-1], payload(handler)))
            return
        if len(parts) == 4 and parts[1:3] == ['api', 'recovery']:
            order_id, order = service.recovery(parts[3], payload(handler))
            json_response(handler, order, headers={'X-Read-Id': order_id})
            return
    raise Problem(404, 'unknown_route', '没有该操作')
