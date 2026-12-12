import json


def respond(handler, status, body, content_type, headers=None):
    handler.send_response(status)
    handler.send_header('Content-Type', content_type)
    handler.send_header('Content-Length', str(len(body)))
    handler.send_header('Cache-Control', 'no-store')
    handler.send_header('X-Content-Type-Options', 'nosniff')
    for name, value in (headers or {}).items():
        handler.send_header(name, str(value))
    handler.end_headers()
    if handler.command != 'HEAD':
        handler.wfile.write(body)


def json_response(handler, value, status=200, headers=None):
    data = json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()
    respond(handler, status, data, 'application/json; charset=utf-8', headers)
