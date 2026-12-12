from marlwindow import audit
from marlwindow.control import change
from marlwindow.delivery import send_page
from marlwindow.errors import Problem
from marlwindow.request import integer, payload, route
from marlwindow.response import json_response, respond
from marlwindow.static import asset


def _query_one(query, name, default=''):
    values = query.get(name)
    return values[0] if values else default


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
        if root == '/api/audit/chain':
            json_response(handler, service.audit.chain_view())
            return
        if root == '/api/audit/verify':
            result = audit.verify_approval(
                service,
                _query_one(query, 'approval'),
                _query_one(query, 'operator'),
                _query_one(query, 'role', 'duty'))
            json_response(handler, result)
            return
        if len(parts) == 4 and parts[1:3] == ['api', 'shelves']:
            shelf = service.archive.shelf(parts[3])
            json_response(handler, {'name': shelf.name, 'extent': shelf.extent,
                                    'pages': [page.public() for page in shelf.pages.values()]})
            return
        if len(parts) == 4 and parts[1:3] == ['api', 'approvals']:
            json_response(handler, audit.dossier(service, parts[3]))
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
        body = payload(handler)
        if root in ('/api/profile/publish', '/api/profile/restore'):
            if root == '/api/profile/publish' and 'approval_id' in body:
                json_response(handler, audit.publish_approved(service, body))
            else:
                json_response(handler, change(service, parts[-1], body))
            return
        if root == '/api/approvals':
            json_response(handler, audit.create_approval(service, body), status=201)
            return
        if len(parts) == 5 and parts[1:3] == ['api', 'approvals'] and parts[4] == 'close':
            json_response(handler, audit.close_approval(service, parts[3], body))
            return
    raise Problem(404, 'unknown_route', '没有该操作')
