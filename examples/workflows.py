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
from time import monotonic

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
                          '/telemetry.js': 'renderEvents', '/warmup.js': 'setupWarmup'}.items():
        code, _, body, _ = client.call(path)
        assert code == 200 and content in body.decode()
    code, _, home, _ = client.call('/')
    assert '页预热' in home.decode()
    assert client.call('/missing')[0] == 404
    assert client.data('/api/shelves')[0]['name'] == 'mosaic'
    state = client.data('/api/state')
    changed = client.profile(resident_bytes=65536)
    assert changed['edition'] == state['gate']['edition'] + 1
    assert client.data('/api/state')['resident']['budget'] == 65536
    assert 'warmup' in state and state['warmup']['active_jobs'] == 0
    return {'assets': 8, 'missing': 404, 'edition': changed['edition']}


def warmup(client):
    # 单名额 + 120ms 冷读间隔，让预热的入闸、取消都可被观察
    client.profile(workers=1, queue=16, wait_ms=2000, read_gap_ms=120, resident_bytes=262144)

    # 1) 一次提交 mosaic/0..3：已预热、缺页分开核对
    job = client.wait_warmup(client.warmup([('mosaic', n) for n in range(4)])['id'])
    by_page = {item['page']: item for item in job['pages']}
    assert job['state'] == 'completed'
    assert {by_page[n]['state'] for n in (0, 1, 2)} == {'ready'}
    assert by_page[3]['state'] == 'missing' and by_page[3]['code'] == 'absent_page'

    # 2) 命中的预热页随后实读：报命中且正文逐页核对正确
    for number in (0, 1, 2):
        item = client.page('mosaic', number)
        declared = next(p for p in client.data('/api/shelves/mosaic')['pages']
                        if p['number'] == number)
        assert item['status'] == 200 and item['residency'] == 'hit'
        assert item['digest'] == declared['sha256']
    assert client.page('mosaic', 3)['status'] == 404

    # 3) 预热途中取消：取消后未开始的页不再读取
    cancelling = client.warmup([('kiln', n) for n in range(6)])
    client.observe(lambda state: any(
        j['id'] == cancelling['id'] and any(p['state'] == 'running' for p in j['pages'])
        for j in state['warmup']['jobs']))
    cancelled = client.cancel_warmup(cancelling['id'])
    final = client.wait_warmup(cancelling['id'])
    states = {(p['shelf'], p['page']): p['state'] for p in final['pages']}
    assert cancelled['state'] in ('running', 'cancelled') and final['state'] == 'cancelled'
    assert not any(state == 'running' for state in states.values())
    assert any(state == 'cancelled' for state in states.values())

    # 4) 重试含缺页和大于整个驻留额度的页：未驻留内容不得报告为命中准备好
    retry = client.wait_warmup(client.warmup([('mosaic', 3), ('kiln', 5), ('kiln', 6),
                                              ('mosaic', 0)])['id'])
    retry_pages = {(p['shelf'], p['page']): p for p in retry['pages']}
    assert retry_pages[('mosaic', 3)]['state'] == 'missing'
    assert retry_pages[('kiln', 5)]['state'] == 'unresident'
    assert retry_pages[('kiln', 6)]['state'] == 'unresident'
    assert retry_pages[('mosaic', 0)]['state'] in ('ready', 'hit')
    resident = client.data('/api/state')['resident']
    assert resident['bytes'] <= 262144
    # 超额度页没有进入驻留，实读仍是冷解包
    oversize = client.page('kiln', 5)
    assert oversize['status'] == 200 and oversize['residency'] == 'expanded'
    assert client.data('/api/state')['resident']['bytes'] <= 262144

    # 5) 4 名额 + 38ms 冷读间隔下，并发实读 mosaic/5 与三个 kiln 页，p95 不超过 150ms
    client.profile(workers=4, queue=16, wait_ms=2000, read_gap_ms=38, resident_bytes=262144)
    gate = client.data('/api/state')['gate']
    client.data('/api/profile/publish',
                {'expected': gate['edition'], 'profile': {**gate['profile'], 'resident_bytes': 0}})
    gate = client.data('/api/state')['gate']
    client.data('/api/profile/publish',
                {'expected': gate['edition'], 'profile': {**gate['profile'], 'resident_bytes': 262144}})
    targets = [('mosaic', 5), ('kiln', 0), ('kiln', 1), ('kiln', 2)]
    declared = {name: {p['number']: p['sha256'] for p in client.data(f'/api/shelves/{name}')['pages']}
                for name, _ in targets}
    with ThreadPoolExecutor(max_workers=4) as pool:
        reads = list(pool.map(lambda item: client.page(*item), targets))
    measured = summary(reads)
    assert all(item['status'] == 200 and item['digest'] == declared[name][page]
               for (name, page), item in zip(targets, reads))
    assert measured['p95_ms'] <= 150
    assert client.data('/api/state')['resident']['bytes'] <= 262144
    return {'job': job['id'], 'retry': retry['id'], 'cancelled': cancelling['id'],
            'retry_states': {f'{k[0]}/{k[1]}': v['state'] for k, v in retry_pages.items()},
            'foreground': measured, 'resident': client.data('/api/state')['resident']}


WORKFLOWS = {'catalog': catalog, 'checked-page': checked_page, 'range': range_read, 'residency': residency,
             'queue': queue, 'publish-live': publish_live, 'restore-live': restore_live,
             'observations': observations, 'warmup': warmup, 'damaged-media': media,
             'disconnect': disconnect, 'web': web}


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
