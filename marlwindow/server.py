from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socket import SOL_SOCKET, SO_SNDBUF
from threading import BoundedSemaphore

from marlwindow.errors import Problem
from marlwindow.response import json_response
from marlwindow.routes import serve_route


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.setsockopt(SOL_SOCKET, SO_SNDBUF, 64 * 1024)
        self.request.settimeout(4)
        super().setup()

    def run_request(self):
        try:
            serve_route(self)
        except Problem as exc:
            try:
                body = {'error': exc.code, 'message': str(exc)}
                if exc.details:
                    body['details'] = exc.details
                json_response(self, body, exc.status)
            except (ConnectionError, TimeoutError):
                self.close_connection = True
        except OSError as exc:
            if isinstance(exc, (ConnectionError, TimeoutError)):
                self.close_connection = True
            else:
                raise

    do_GET = do_POST = run_request

    def log_message(self, *_):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, address, service):
        self.service = service
        self.connections = BoundedSemaphore(160)
        super().__init__(address, Handler)

    def process_request(self, request, address):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.connections.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.connections.release()
