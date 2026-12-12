"""Run bounded production workflows against a disposable local server."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from examples.client import Client
from examples.traffic import summary
from marlwindow.demo import create, demo_bytes


@contextmanager
def local_node(*, damaged=False):
    with TemporaryDirectory(prefix='marlwindow-') as directory:
        create(directory)
        if damaged:
            with (Path(directory) / 'ribbon.pack').open('r+b') as stream:
                original = stream.read(1)
                stream.seek(0)
                stream.write(bytes([original[0] ^ 1]))
        with subprocess.Popen([sys.executable, '-m', 'marlwindow', '--archive', directory, '--port', '0'],
                              stdout=subprocess.PIPE, text=True) as node:
            try:
                address = json.loads(node.stdout.readline())
                yield Client(f"http://127.0.0.1:{address['port']}")
            finally:
                node.terminate()
                node.wait(timeout=5)


def catalog(client):
    listing = client.data('/api/shelves')
    shelves = {item['name']: client.data(f"/api/shelves/{item['name']}") for item in listing}
    assert sum(len(item['pages']) for item in shelves.values()) == 25
    pages = shelves['mosaic']['pages']
    assert pages[3]['logical'] - (pages[2]['logical'] + pages[2]['size']) == 16384
    assert client.data('/api/shelves/missing', status=404)['error'] == 'unknown_shelf'
    return {'pages': 25, 'gap_bytes': 16384, 'dictionary_families': len({p['dictionary'] for p in pages if p['dictionary']})}


def checked_page(client):
    observed = []
    for shelf in client.data('/api/shelves'):
        name = shelf['name']
        for page in client.data(f'/api/shelves/{name}')['pages']:
            item = client.page(name, page['number'])
            assert item['status'] == 200 and item['digest'] == page['sha256'] and item['size'] == page['size']
            observed.append(item)
    assert client.page('mosaic', 3)['status'] == 404
    return summary(observed)


def range_read(client):
    status, fields, data, _ = client.call('/api/pages/mosaic/1', headers={'Range': 'bytes=32761-32777'})
    assert status == 206 and fields['Content-Range'] == 'bytes 32761-32777/49152'
    assert data == demo_bytes('mosaic', 1, 49152)[32761:32778]
    tail = client.page('mosaic', 1, '49151-')
    assert tail['status'] == 206 and tail['size'] == 1
    assert client.page('mosaic', 1, '49152-')['status'] == 416
    return {'partial_bytes': len(data), 'tail_bytes': tail['size'], 'invalid': 416}


def residency(client):
    client.profile(resident_bytes=32768)
    first = client.page('mosaic', 0)
    hot = client.page('mosaic', 0)
    large = client.page('mosaic', 1)
    before = client.data('/api/state')['resident']
    changed = client.profile(resident_bytes=0)
    after = client.data('/api/state')['resident']
    cold = client.page('mosaic', 0)
    assert [item['residency'] for item in (first, hot, large, cold)] == ['expanded', 'hit', 'expanded', 'expanded']
    assert first['digest'] == cold['digest'] and before['bytes'] == 32768 and after['bytes'] == 0
    return {'before': before, 'after': after, 'edition': changed['edition']}


def queue(client):
    client.profile(workers=1, queue=1, wait_ms=30, read_gap_ms=155, resident_bytes=0)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(client.page, 'kiln', 0)
        client.observe(lambda state: state['gate']['active'] == 1)
        waiting = pool.submit(client.page, 'kiln', 1)
        client.observe(lambda state: state['gate']['waiting'] == 1)
        excess = client.page('kiln', 2)
        a, b = first.result(), waiting.result()
    totals = client.data('/api/state')['totals']
    assert (a['status'], b['status'], excess['status']) == (200, 503, 503)
    assert totals['queue_full'] == totals['queue_expired'] == 1
    return {'completed_ms': a['ms'], 'expired_ms': b['ms'], 'immediate_ms': excess['ms'], 'totals': totals}


def deadline(client):
    declared = {page['number']: page['sha256'] for page in client.data('/api/shelves/kiln')['pages']}
    client.profile(workers=1, queue=8, wait_ms=800, read_gap_ms=180, resident_bytes=0)

    def pair(second_ms):
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(client.page, 'kiln', 0)
            client.observe(lambda state: state['gate']['active'] == 1)
            second = pool.submit(client.page, 'kiln', 1, None, second_ms)
            return first.result(), second.result()

    def prepares(outcome):
        return [row for row in client.data('/api/events?limit=80')['events']
                if row['stage'] == 'prepare' and row['outcome'] == outcome]

    first, second = pair(100)
    assert first['status'] == 200 and first['digest'] == declared[0]
    assert second['status'] == 503 and second['error'] == 'deadline_exceeded' and second['ms'] <= 130
    queued = prepares('deadline_exceeded')[-1]
    assert queued['queue_ms'] is None and queued['deadline_ms'] == 100

    first, second = pair(240)
    assert first['status'] == 200 and first['digest'] == declared[0]
    assert second['status'] == 503 and second['error'] == 'deadline_exceeded'
    crossed = prepares('deadline_exceeded')[-1]
    assert crossed['deadline_ms'] == 240
    assert 150 <= crossed['queue_ms'] < 235 <= crossed['elapsed_ms']

    first, second = pair(400)
    assert first['status'] == 200 and first['digest'] == declared[0]
    assert second['status'] == 200 and second['digest'] == declared[1] and second['ms'] < 400
    long_ms = second['ms']

    raw = socket.socket()
    raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
    raw.settimeout(5)
    raw.connect((client.host, client.port))
    try:
        raw.sendall(b'GET /api/pages/kiln/2 HTTP/1.0\r\nHost: localhost\r\nX-Deadline-Ms: 450\r\n\r\n')
        head = b''
        while b'\r\n\r\n' not in head:
            chunk = raw.recv(4096)
            if not chunk:
                break
            head += chunk
        head, _, body = head.partition(b'\r\n\r\n')
        assert b' 200 ' in head.split(b'\r\n', 1)[0]
        read_id = next(line.split(b':', 1)[1].strip() for line in head.split(b'\r\n')
                       if line.lower().startswith(b'x-read-id'))
        sleep(0.6)
        received = len(body)
        try:
            while True:
                chunk = raw.recv(65536)
                if not chunk:
                    break
                received += len(chunk)
        except (TimeoutError, ConnectionError):
            pass
    finally:
        raw.close()
    assert received < 1024 * 1024
    sends = [row for row in client.data('/api/events?limit=80')['events']
             if row['stage'] == 'send' and str(row['request']) == read_id.decode()]
    assert sends and sends[-1]['outcome'] == 'deadline_exceeded' and sends[-1]['bytes'] is None
    totals = client.data('/api/state')['totals']
    return {'short_ms': queued['elapsed_ms'], 'crossed_queue_ms': crossed['queue_ms'],
            'crossed_elapsed_ms': crossed['elapsed_ms'], 'long_ms': long_ms,
            'slow_received_bytes': received, 'slow_send': sends[-1]['outcome'],
            'deadline_exceeded': totals.get('deadline_exceeded', 0)}


def deadline_live(client):
    declared = {page['number']: page['sha256'] for page in client.data('/api/shelves/kiln')['pages']}
    before = client.data('/api/state')['process']
    old = client.profile(workers=1, queue=8, wait_ms=800, read_gap_ms=180, resident_bytes=0)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(client.page, 'kiln', 0)
        client.observe(lambda state: state['gate']['active'] == 1)
        second = pool.submit(client.page, 'kiln', 1, None, 100)
        client.observe(lambda state: state['gate']['waiting'] == 1)
        new = client.profile(read_gap_ms=120)
        a, b = first.result(), second.result()
    c = client.page('kiln', 2, None, 1500)
    d = client.page('kiln', 3)
    after = client.data('/api/state')['process']
    assert a['status'] == 200 and a['digest'] == declared[0]
    assert a['edition'] == str(old['edition']) and a['ms'] > 150
    assert b['status'] == 503 and b['error'] == 'deadline_exceeded' and b['ms'] <= 130
    assert new['edition'] == old['edition'] + 1
    assert c['status'] == 200 and c['digest'] == declared[2] and c['edition'] == str(new['edition'])
    assert d['status'] == 200 and d['digest'] == declared[3] and d['ms'] < 150
    assert before['instance'] == after['instance'] and before['pid'] == after['pid']
    return {'original_ms': a['ms'], 'short_ms': b['ms'], 'long_ms': c['ms'], 'plain_ms': d['ms'],
            'editions': [old['edition'], new['edition']], 'pid': after['pid']}


def publish_live(client):
    old = client.profile(workers=1, read_gap_ms=180, resident_bytes=0)
    before = client.data('/api/state')['process']
    with ThreadPoolExecutor(max_workers=1) as pool:
        in_flight = pool.submit(client.page, 'kiln', 0)
        client.observe(lambda state: state['gate']['active'] == 1)
        new = client.profile(workers=3, read_gap_ms=0)
        next_read = client.page('mosaic', 0)
        prior = in_flight.result()
    after = client.data('/api/state')['process']
    assert [item['edition'] for item in (prior, next_read)] == [str(old['edition']), str(new['edition'])]
    assert prior['status'] == next_read['status'] == 200 and before['instance'] == after['instance']
    stale = client.data('/api/profile/publish', {'expected': old['edition'], 'profile': old['profile']}, status=409)
    return {'original_ms': prior['ms'], 'new_ms': next_read['ms'], 'editions': [old['edition'], new['edition']],
            'pid': after['pid'], 'conflict': stale['error']}


def restore_live(client):
    default = client.data('/api/state')['gate']
    changed = client.profile(resident_bytes=0, read_gap_ms=40)
    cold = client.page('mosaic', 0)
    result = client.data('/api/profile/restore', {'expected': changed['edition'], 'target': default['edition']})
    fresh, hot = client.page('mosaic', 0), client.page('mosaic', 0)
    assert result['edition'] > changed['edition'] and result['profile'] == default['profile']
    assert hot['residency'] == 'hit' and cold['digest'] == fresh['digest'] == hot['digest']
    assert client.data('/api/profile/restore', {'expected': result['edition'], 'target': 99}, status=404)['error'] == 'unknown_edition'
    return {'cold_ms': cold['ms'], 'restored_ms': fresh['ms'], 'hot_ms': hot['ms'], 'edition': result['edition']}


def observations(client):
    calls = [client.page('mosaic', 2), client.page('mosaic', 2), client.page('mosaic', 3)]
    state = client.data('/api/state')
    events = client.data('/api/events?limit=8')['events']
    assert {row['outcome'] for row in events} == {'hit', 'sent', 'expanded', 'absent_page'}
    assert {str(row['request']) for row in events if row['stage'] == 'send'} == {item['request'] for item in calls[:2]}
    return {'process': state['process'], 'events': len(events), 'outcomes': state['totals']}


def media(client):
    first = client.page('ribbon', 0)
    second = client.page('ribbon', 1)
    assert first['status'] == 422 and second['status'] == 200
    assert client.data('/api/state')['totals']['unverified_page'] == 1
    return {'unverified': first['status'], 'next': second['status']}


def disconnect(client):
    before = client.data('/api/state')['process']
    raw = socket.socket()
    raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
    raw.settimeout(3)
    raw.connect((client.host, client.port))
    try:
        raw.sendall(b'GET /api/pages/ribbon/0 HTTP/1.0\r\nHost: localhost\r\n\r\n')
        prefix = raw.recv(1024)
        assert b'200 OK' in prefix
        during = client.data('/api/state')['process']
    finally:
        raw.close()
    elapsed = monotonic()
    final = client.observe(lambda state: state['totals'].get('send_aborted') == 1)
    full = client.page('ribbon', 0)
    assert full['status'] == 200 and before['instance'] == during['instance'] == final['process']['instance']
    assert full['digest'] == sha256(demo_bytes('ribbon', 0, 2 * 1024 * 1024)).hexdigest()
    return {'before': before, 'during': during, 'post': client.data('/api/state')['process'],
            'settle_ms': round((monotonic() - elapsed) * 1000, 2), 'followup_ms': full['ms']}


def web(client):
    for path, content in {'/': '页清单', '/desk.css': 'workbench', '/desk.js': 'setupShelves',
                          '/api.js': 'fetch', '/shelves.js': 'SHA-256', '/profiles.js': 'setupProfile',
                          '/telemetry.js': 'renderEvents'}.items():
        code, _, body, _ = client.call(path)
        assert code == 200 and content in body.decode()
    assert client.call('/missing')[0] == 404
    assert client.data('/api/shelves')[0]['name'] == 'mosaic'
    state = client.data('/api/state')
    changed = client.profile(resident_bytes=65536)
    assert changed['edition'] == state['gate']['edition'] + 1
    assert client.data('/api/state')['resident']['budget'] == 65536
    return {'assets': 7, 'missing': 404, 'edition': changed['edition']}


WORKFLOWS = {'catalog': catalog, 'checked-page': checked_page, 'range': range_read, 'residency': residency,
             'queue': queue, 'deadline': deadline, 'deadline-live': deadline_live,
             'publish-live': publish_live, 'restore-live': restore_live,
             'observations': observations, 'damaged-media': media, 'disconnect': disconnect, 'web': web}


def main():
    parser = argparse.ArgumentParser(description='端到端复演垩窗已支持的生产操作')
    parser.add_argument('workflow', choices=[*WORKFLOWS, 'all'])
    args = parser.parse_args()
    for name, workflow in WORKFLOWS.items():
        if args.workflow not in (name, 'all'):
            continue
        with local_node(damaged=name == 'damaged-media') as client:
            print(json.dumps({'workflow': name, **workflow(client)}, ensure_ascii=False))


if __name__ == '__main__':
    main()
