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

    def profile(self, shelf=None, **updates):
        gate = self.data('/api/state')['gate']
        if shelf is None:
            return self.data('/api/profile/publish',
                             {'expected': gate['edition'],
                              'profile': {**gate['profile'], **updates}})
        entry = gate['shelves'][shelf]
        return self.data('/api/profile/publish',
                         {'expected': entry['edition'], 'shelf': shelf,
                          'profile': {**entry['profile'], **updates}})

    def restore_profile(self, target, expected=None, shelf=None, status=200):
        if expected is None:
            gate = self.data('/api/state')['gate']
            expected = gate['edition'] if shelf is None else gate['shelves'][shelf]['edition']
        body = {'expected': expected, 'target': target}
        if shelf is not None:
            body['shelf'] = shelf
        return self.data('/api/profile/restore', body, status=status)

    def shelf_profile(self, shelf):
        return self.data(f'/api/shelves/{shelf}/profile')

    def page(self, shelf, page, interval=None):
        headers = {'Range': f'bytes={interval}'} if interval is not None else {}
        status, fields, data, time = self.call(f'/api/pages/{shelf}/{page}', headers=headers)
        return {'status': status, 'size': len(data), 'ms': time,
                'digest': sha256(data).hexdigest(), 'edition': fields.get('X-Edition'),
                'scope': fields.get('X-Policy-Scope'),
                'residency': fields.get('X-Residency'), 'request': fields.get('X-Read-Id')}
