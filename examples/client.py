import http.client
import json
from hashlib import sha256
from time import monotonic, sleep
from urllib.parse import urlsplit


class Client:
    def __init__(self, address):
        parsed = urlsplit(address)
        self.host = parsed.hostname
        self.port = parsed.port

    def call(self, path, body=None, headers=None):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=6)
        before = monotonic()
        headers = headers or {}
        try:
            if body is None:
                conn.request('GET', path, headers=headers)
            else:
                conn.request('POST', path, json.dumps(body), {'Content-Type': 'application/json'})
            result = conn.getresponse()
            data = result.read()
            return result.status, result.headers, data, round((monotonic() - before) * 1000, 2)
        finally:
            conn.close()

    def data(self, path, body=None, status=200):
        code, _, content, _ = self.call(path, body=body)
        result = json.loads(content)
        if code != status:
            raise RuntimeError(f'{path}: {code} {result}')
        return result

    def observe(self, condition, timeout=2):
        until = monotonic() + timeout
        while monotonic() < until:
            state = self.data('/api/state')
            if condition(state):
                return state
            sleep(.005)
        raise RuntimeError('所需运行状态未出现')

    def profile(self, **updates):
        gate = self.data('/api/state')['gate']
        return self.data('/api/profile/publish', {'expected': gate['edition'],
                                                  'profile': {**gate['profile'], **updates}})

    def page(self, shelf, page, interval=None, deadline_ms=None):
        headers = {}
        if interval is not None:
            headers['Range'] = f'bytes={interval}'
        if deadline_ms is not None:
            headers['X-Deadline-Ms'] = str(deadline_ms)
        before = monotonic()
        try:
            status, fields, data, time = self.call(f'/api/pages/{shelf}/{page}', headers=headers)
        except (http.client.HTTPException, ConnectionError, TimeoutError) as exc:
            return {'status': 0, 'size': 0, 'ms': round((monotonic() - before) * 1000, 2),
                    'digest': None, 'edition': None, 'residency': None, 'request': None,
                    'error': f'undelivered:{type(exc).__name__}'}
        result = {'status': status, 'size': len(data), 'ms': time,
                  'digest': sha256(data).hexdigest(), 'edition': fields.get('X-Edition'),
                  'residency': fields.get('X-Residency'), 'request': fields.get('X-Read-Id')}
        if status >= 400:
            try:
                result['error'] = json.loads(data).get('error')
            except ValueError:
                result['error'] = None
        return result
