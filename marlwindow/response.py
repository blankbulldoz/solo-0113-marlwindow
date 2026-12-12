import json
from time import monotonic


def respond(handler, status, body, content_type, headers=None, deadline=None):
    handler.send_response(status)
    handler.send_header('Content-Type', content_type)
    handler.send_header('Content-Length', str(len(body)))
    handler.send_header('Cache-Control', 'no-store')
    handler.send_header('X-Content-Type-Options', 'nosniff')
    for name, value in (headers or {}).items():
        handler.send_header(name, str(value))
    handler.end_headers()
    if handler.command != 'HEAD':
        if deadline is None:
            handler.wfile.write(body)
        else:
            write_within(handler.request, body, deadline)


def write_within(sock, body, deadline):
    view = memoryview(body)
    while view:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError('页面发送超出客户端期限')
        sock.settimeout(min(4, remaining))
        sent = sock.send(view)
        view = view[sent:]


def json_response(handler, value, status=200):
    data = json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()
    respond(handler, status, data, 'application/json; charset=utf-8')
