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
            policy = service.gate.scope_status(shelf.name)
            json_response(handler, {'name': shelf.name, 'extent': shelf.extent,
                                    'pages': [page.public() for page in shelf.pages.values()],
                                    'policy': policy})
            return
        if len(parts) == 5 and parts[1:3] == ['api', 'shelves'] and parts[4] == 'profile':
            json_response(handler, service.gate.scope_status(parts[3]))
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
            body = payload(handler)
            query_shelf = query.get('shelf', [None])[0]
            json_response(handler, change(service, parts[-1], body, path_shelf=query_shelf))
            return
        # 卷作用域入口：/api/shelves/{shelf}/profile/{publish|restore}
        if (len(parts) == 6 and parts[1:3] == ['api', 'shelves']
                and parts[4] == 'profile' and parts[5] in ('publish', 'restore')):
            body = payload(handler)
            json_response(handler, change(service, parts[5], body, path_shelf=parts[3]))
            return
        # 便捷别名：POST /api/shelves/{shelf}/profile，按正文键区分发布/复原
        if (len(parts) == 5 and parts[1:3] == ['api', 'shelves'] and parts[4] == 'profile'):
            body = payload(handler)
            action = 'restore' if 'target' in body else 'publish'
            json_response(handler, change(service, action, body, path_shelf=parts[3]))
            return
    raise Problem(404, 'unknown_route', '没有该操作')
