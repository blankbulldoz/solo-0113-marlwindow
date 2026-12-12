"""Run bounded production workflows against a disposable local server."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
import json
from math import ceil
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


def _gate(client):
    return client.data('/api/state')['gate']


def _publish(client, expected, profile, shelf=None, path=False):
    if path:
        return client.data(f'/api/shelves/{shelf}/profile/publish',
                           {'expected': expected, 'profile': profile})
    body = {'expected': expected, 'profile': profile}
    if shelf is not None:
        body['shelf'] = shelf
    return client.data('/api/profile/publish', body)


def _restore(client, expected, target, shelf=None, status=200, path=False):
    if path:
        return client.data(f'/api/shelves/{shelf}/profile/restore',
                           {'expected': expected, 'target': target}, status=status)
    body = {'expected': expected, 'target': target}
    if shelf is not None:
        body['shelf'] = shelf
    return client.data('/api/profile/restore', body, status=status)


def _prepare_event(client, request_id):
    events = client.data('/api/events?limit=256')['events']
    rows = [event for event in events
            if event.get('stage') == 'prepare'
            and str(event.get('request')) == str(request_id)]
    return rows[-1] if rows else None


def _p95(values):
    ordered = sorted(values)
    return ordered[ceil(len(ordered) * 0.95) - 1]


def shelf_shift(client):
    """局部换档闭环：mosaic 单独切到 0ms，ribbon 保持旧冷读档。

    覆盖：全局 140ms 双卷等待 → 卷级发布 → 两卷有效档位/字节核对 →
    交错读与 p95/冷读门槛 → 第二值班员全局新档 → 旧观察的冲突与合法复原
    （作用域隔离）→ 旧档在途请求跨越两次发布与复原仍按旧档交付。
    """
    declared = {name: {page['number']: page['sha256']
                       for page in client.data(f'/api/shelves/{name}')['pages']}
                for name in ('mosaic', 'ribbon')}
    instance = client.data('/api/state')['process']['instance']
    report = {'checks': {}}

    def check(name, condition, detail=None):
        assert condition, f'{name} 失败：{detail}'
        report['checks'][name] = detail if detail is not None else True

    # 1) 全局旧档：冷读间隔 140ms，驻留关闭；mosaic 与 ribbon 都必须等待。
    gate = _gate(client)
    old_global = {**gate['profile'], 'read_gap_ms': 140, 'resident_bytes': 0}
    published = _publish(client, gate['edition'], old_global)
    g_old = published['edition']
    check('global-publish-still-works',
          published['profile']['read_gap_ms'] == 140
          and published['profile']['resident_bytes'] == 0, {'edition': g_old})

    for name, number in (('mosaic', 0), ('ribbon', 0)):
        item = client.page(name, number)
        event = _prepare_event(client, item['request'])
        check(f'baseline-both-wait-{name}',
              item['status'] == 200 and item['digest'] == declared[name][number]
              and item['edition'] == str(g_old) and event['read_ms'] >= 120,
              {'client_ms': item['ms'], 'cold_read_ms': event['read_ms'],
               'edition': item['edition']})

    # 2) 只给 mosaic 做局部发布：同一套五项档位，仅冷读间隔改成 0。
    gate = _gate(client)
    mosaic_gear = {**gate['profile'], 'read_gap_ms': 0}
    mosaic_pub = _publish(client, gate['edition'], mosaic_gear, shelf='mosaic')
    m1 = mosaic_pub['edition']
    check('shelf-publish-response', mosaic_pub['scope'] == 'shelf'
          and mosaic_pub['shelf'] == 'mosaic' and m1 == 1
          and mosaic_pub['profile'] == mosaic_gear,
          {'edition': m1, 'profile': mosaic_pub['profile']})

    state = client.data('/api/state')
    shelves = state['gate']['shelves']
    check('state-shows-both-gears',
          shelves['mosaic']['scope'] == 'shelf' and shelves['mosaic']['edition'] == m1
          and shelves['mosaic']['profile']['read_gap_ms'] == 0
          and shelves['ribbon']['scope'] == 'global' and shelves['ribbon']['edition'] == g_old
          and shelves['ribbon']['profile']['read_gap_ms'] == 140,
          {'mosaic_gap': shelves['mosaic']['profile']['read_gap_ms'],
           'ribbon_edition': shelves['ribbon']['edition'],
           'ribbon_gap': shelves['ribbon']['profile']['read_gap_ms']})
    mosaic_policy = client.data('/api/shelves/mosaic/profile')
    ribbon_policy = client.data('/api/shelves/ribbon/profile')
    check('shelf-profile-entry',
          mosaic_policy['edition'] == m1 and mosaic_policy['profile']['read_gap_ms'] == 0
          and ribbon_policy['edition'] == g_old
          and ribbon_policy['profile']['read_gap_ms'] == 140,
          {'mosaic_edition': mosaic_policy['edition'],
           'ribbon_edition': ribbon_policy['edition']})
    shelf_detail = client.data('/api/shelves/mosaic')
    check('shelf-detail-carries-policy',
          shelf_detail['policy']['edition'] == m1
          and shelf_detail['policy']['profile']['read_gap_ms'] == 0)

    # 3) 两卷交错各读两页：m0, r0, m1, r1；逐页核对摘要与实际代次。
    interleaved = [('mosaic', 0), ('ribbon', 0), ('mosaic', 1), ('ribbon', 1)]
    rows = []
    for name, number in interleaved:
        item = client.page(name, number)
        event = _prepare_event(client, item['request'])
        rows.append((name, number, item, event))
        expected_edition = str(m1 if name == 'mosaic' else g_old)
        check(f'interleaved-receipt-{name}-{number}',
              item['status'] == 200 and item['digest'] == declared[name][number]
              and item['edition'] == expected_edition
              and event['scope'] == ('shelf' if name == 'mosaic' else 'global'),
              {'ms': item['ms'], 'cold_read_ms': event['read_ms'],
               'edition': item['edition'], 'scope': event['scope']})

    mosaic_cold = [event['read_ms'] for name, _, _, event in rows if name == 'mosaic']
    ribbon_cold = [event['read_ms'] for name, _, _, event in rows if name == 'ribbon']
    check('interleaved-mosaic-fast', all(value < 45 for value in mosaic_cold),
          {'cold_read_ms': mosaic_cold})
    check('interleaved-ribbon-keeps-old-gap', all(value >= 120 for value in ribbon_cold),
          {'cold_read_ms': ribbon_cold})

    # 页内范围同样按 mosaic 局部档交付，字节与确定性样本逐字节一致。
    status, fields, data, _ = client.call('/api/pages/mosaic/1',
                                          headers={'Range': 'bytes=100-199'})
    check('range-under-shelf-gear',
          status == 206 and data == demo_bytes('mosaic', 1, 49152)[100:200]
          and fields.get('X-Edition') == str(m1)
          and fields.get('X-Policy-Scope') == 'shelf'
          and fields.get('X-Page-SHA256') == declared['mosaic'][1],
          {'status': status, 'bytes': len(data), 'edition': fields.get('X-Edition')})

    # 足够多样本计算完整读取 p95（驻留关闭，每次都是冷读）。
    mosaic_samples = []
    for index in range(24):
        number = 0 if index % 2 == 0 else 1
        item = client.page('mosaic', number)
        assert item['status'] == 200 and item['digest'] == declared['mosaic'][number]
        mosaic_samples.append(item['ms'])
    mosaic_p95 = _p95(mosaic_samples)
    check('mosaic-full-read-p95<=45ms', mosaic_p95 <= 45,
          {'p95_ms': mosaic_p95, 'max_ms': max(mosaic_samples), 'samples': len(mosaic_samples)})
    report['timing'] = {'mosaic_p95_ms': mosaic_p95, 'mosaic_max_ms': max(mosaic_samples),
                        'mosaic_interleaved_cold_ms': mosaic_cold,
                        'ribbon_interleaved_cold_ms': ribbon_cold}

    # 4) 另一个值班员用最新全局观察先发全局新档（仍走既有全局入口、不带 shelf）。
    gate = _gate(client)
    assert gate['edition'] == g_old
    global_new_gear = {**gate['profile'], 'read_gap_ms': 180}
    global_new = _publish(client, gate['edition'], global_new_gear)
    g_new = global_new['edition']
    check('officer-global-new-gear', g_new == g_old + 1
          and global_new['profile']['read_gap_ms'] == 180, {'edition': g_new})

    # 用此前对 mosaic 的旧观察（局部代次 m1）复原 mosaic：
    # 全局链推进不影响卷链，这是合法复原，产生新卷代次且只影响 mosaic。
    legit = _restore(client, expected=m1, target=m1, shelf='mosaic')
    m2 = legit['edition']
    check('legitimate-shelf-restore-after-global-change',
          legit['scope'] == 'shelf' and m2 == m1 + 1 and legit['profile'] == mosaic_gear,
          {'edition': m2, 'profile': legit['profile']})
    after = _gate(client)
    check('restore-does-not-rollback-global',
          after['edition'] == g_new and after['profile']['read_gap_ms'] == 180,
          {'global_edition': after['edition'], 'global_gap': after['profile']['read_gap_ms']})
    check('restore-does-not-overwrite-ribbon',
          after['shelves']['ribbon']['scope'] == 'global'
          and after['shelves']['ribbon']['edition'] == g_new
          and after['shelves']['ribbon']['profile']['read_gap_ms'] == 180,
          after['shelves']['ribbon'])
    check('restore-keeps-mosaic-gear',
          after['shelves']['mosaic']['edition'] == m2
          and after['shelves']['mosaic']['profile']['read_gap_ms'] == 0,
          after['shelves']['mosaic'])

    # 冲突与未知历史必须与合法复原区分开。
    stale_restore = _restore(client, expected=m1, target=m1, shelf='mosaic', status=409)
    check('stale-shelf-observation->409', stale_restore['error'] == 'edition_conflict',
          stale_restore)
    stale_global = client.data('/api/profile/publish',
                               {'expected': g_old, 'profile': global_new_gear}, status=409)
    check('stale-global-observation->409', stale_global['error'] == 'edition_conflict',
          stale_global)
    unknown_target = _restore(client, expected=m2, target=99, shelf='mosaic', status=404)
    check('unknown-shelf-history->404', unknown_target['error'] == 'unknown_edition',
          unknown_target)
    unknown_shelf = client.data('/api/profile/publish',
                                {'expected': g_new, 'profile': global_new_gear, 'shelf': 'kiln-2'},
                                status=404)
    check('unknown-shelf->404', unknown_shelf['error'] == 'unknown_shelf', unknown_shelf)

    # 5) 留一个按旧档（mosaic 220ms）已入场的在途请求；在原进程内完成
    #    两次发布与两次复原（其中一次走卷路径入口），在途请求必须仍按旧档交付。
    m_current = after['shelves']['mosaic']
    old_gear = {**m_current['profile'], 'read_gap_ms': 220}
    m_old_pub = _publish(client, m2, old_gear, shelf='mosaic')
    m_old = m_old_pub['edition']
    check('inflight-old-gear-published', m_old == m2 + 1
          and m_old_pub['profile']['read_gap_ms'] == 220, {'edition': m_old})

    with ThreadPoolExecutor(max_workers=1) as pool:
        inflight = pool.submit(client.page, 'mosaic', 0)
        client.observe(lambda state: state['gate']['active'] == 1)
        publish_one = _publish(client, m_old, {**old_gear, 'read_gap_ms': 0}, shelf='mosaic')
        m4 = publish_one['edition']
        restore_one = _restore(client, m4, m_old, shelf='mosaic')
        m5 = restore_one['edition']
        publish_two = _publish(client, m5, {**old_gear, 'read_gap_ms': 0},
                               shelf='mosaic', path=True)
        m6 = publish_two['edition']
        restore_two = _restore(client, m6, m4, shelf='mosaic')
        m7 = restore_two['edition']
        prior = inflight.result()

    prior_event = _prepare_event(client, prior['request'])
    check('inflight-request-keeps-old-edition',
          prior['status'] == 200 and prior['edition'] == str(m_old)
          and prior['digest'] == declared['mosaic'][0]
          and prior_event['edition'] == m_old and prior_event['scope'] == 'shelf'
          and prior_event['read_ms'] >= 180,
          {'header_edition': prior['edition'], 'event_edition': prior_event['edition'],
           'cold_read_ms': prior_event['read_ms'], 'client_ms': prior['ms']})
    check('two-publish-two-restore-chain',
          [m4, m5, m6, m7] == [m_old + 1, m_old + 2, m_old + 3, m_old + 4]
          and restore_one['profile'] == old_gear
          and restore_two['profile'] == publish_one['profile'],
          {'editions': [m_old, m4, m5, m6, m7]})

    # 6) 新请求按各自卷的最新有效档交付：mosaic = 最后复原的 0ms 卷代次，
    #    ribbon = 未被局部操作触及的全局 180ms 新档，且始终是同一进程实例。
    fresh_mosaic = client.page('mosaic', 1)
    fresh_m_event = _prepare_event(client, fresh_mosaic['request'])
    fresh_ribbon = client.page('ribbon', 0)
    fresh_r_event = _prepare_event(client, fresh_ribbon['request'])
    check('new-mosaic-uses-latest-shelf-gear',
          fresh_mosaic['status'] == 200 and fresh_mosaic['edition'] == str(m7)
          and fresh_mosaic['digest'] == declared['mosaic'][1]
          and fresh_m_event['read_ms'] < 45 and fresh_mosaic['ms'] <= 45,
          {'edition': fresh_mosaic['edition'], 'cold_read_ms': fresh_m_event['read_ms'],
           'client_ms': fresh_mosaic['ms']})
    check('new-ribbon-uses-latest-global-gear',
          fresh_ribbon['status'] == 200 and fresh_ribbon['edition'] == str(g_new)
          and fresh_ribbon['digest'] == declared['ribbon'][0]
          and fresh_r_event['read_ms'] >= 120,
          {'edition': fresh_ribbon['edition'], 'cold_read_ms': fresh_r_event['read_ms'],
           'client_ms': fresh_ribbon['ms']})
    final_instance = client.data('/api/state')['process']['instance']
    check('same-process-throughout', instance == final_instance,
          {'start': instance[:12], 'end': final_instance[:12]})

    final_gate = _gate(client)
    report['editions'] = {'global': g_new, 'mosaic': m7,
                          'ribbon_observed': final_gate['shelves']['ribbon']['edition']}
    report['timing']['final_ribbon_cold_ms'] = fresh_r_event['read_ms']
    return report


WORKFLOWS = {'catalog': catalog, 'checked-page': checked_page, 'range': range_read, 'residency': residency,
             'queue': queue, 'publish-live': publish_live, 'restore-live': restore_live,
             'observations': observations, 'damaged-media': media, 'disconnect': disconnect,
             'web': web, 'shelf-shift': shelf_shift}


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
