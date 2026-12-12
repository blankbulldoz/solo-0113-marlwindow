"""Run bounded production workflows against a disposable local server."""
import argparse
import json
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from time import monotonic

from examples.client import Client
from examples.traffic import summary, wave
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


WORKFLOWS = {'catalog': catalog, 'checked-page': checked_page, 'range': range_read, 'residency': residency,
             'queue': queue, 'publish-live': publish_live, 'restore-live': restore_live,
             'observations': observations, 'damaged-media': media, 'disconnect': disconnect, 'web': web}


# ---------------------------------------------------------------------------
# 在线换源复演（r001）：
# ribbon 首片损坏 -> 同归档重新生成的备用介质在线接替 -> ribbon/0 与邻页冷读
# 摘要一致且来源可追溯 -> 42ms 冷读间隔/驻留关闭/12 路 p95 <= 300ms ->
# 坏片、清单不符、字典归属不符的候选一律拒绝且原来源继续有效 ->
# 换源期间已入场读取保持终结，mosaic/kiln 穿插正常，进程实例不变。
# ---------------------------------------------------------------------------
RIBBON_SIZE = 2 * 1024 * 1024
PERF_PAGES = [('ribbon', n) for n in (0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3)]
INTERLEAVE_PAGES = [('mosaic', 0), ('kiln', 0), ('mosaic', 1), ('kiln', 1),
                    ('mosaic', 2), ('kiln', 2), ('mosaic', 4), ('kiln', 3)]


def _manifest(root):
    return json.loads((Path(root) / 'shelves.json').read_text())


def _ribbon_entry(root, number):
    for entry in _manifest(root)['shelves']['ribbon']['pages']:
        if entry['number'] == number:
            return entry
    raise KeyError(f'ribbon/{number} 不在清单中')


def _file_sha256(path):
    digest = sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def _corrupt_first_chunk(root):
    """与 damaged-media 同一手法：ribbon.pack 首字节翻转，打坏第 0 页首片。"""
    with (Path(root) / 'ribbon.pack').open('r+b') as stream:
        original = stream.read(1)
        stream.seek(0)
        stream.write(bytes([original[0] ^ 1]))


def _corrupt_chunk(root, number):
    """在指定页压缩片中部翻转一个字节，保证损坏落在该页物理区间内。"""
    entry = _ribbon_entry(root, number)
    with (Path(root) / 'ribbon.pack').open('r+b') as stream:
        stream.seek(entry['offset'] + entry['stored'] // 2)
        current = stream.read(1)[0]
        stream.seek(-1, 1)
        stream.write(bytes([current ^ 0xFF]))


def source_switch_scenario():
    evidence = {}
    with TemporaryDirectory(prefix='marlwindow-switch-') as directory:
        base = Path(directory)
        live = base / 'live'
        spare = base / 'spare-good'
        bad_chunk = base / 'spare-badchunk'
        bad_manifest = base / 'spare-manifest'
        bad_dictref = base / 'spare-dictref'
        bad_dictfile = base / 'spare-dictfile'

        # 现场受损介质：同一确定性演示归档，仅 ribbon 首个压缩片损坏。
        create(str(live))
        _corrupt_first_chunk(live)
        # 从同一演示归档重新生成的备用介质（确定性生成，清单与字节同源）。
        create(str(spare))
        # 负向介质一：清单相同，但 ribbon 第 5 页压缩片损坏。
        shutil.copytree(spare, bad_chunk)
        _corrupt_chunk(bad_chunk, 5)
        # 负向介质二：清单被改（ribbon/0 明文摘要换成另一个合法摘要）。
        shutil.copytree(spare, bad_manifest)
        mutated = _manifest(bad_manifest)
        mutated['shelves']['ribbon']['pages'][0]['sha256'] = '0' * 64
        (bad_manifest / 'shelves.json').write_text(json.dumps(mutated, indent=2))
        # 负向介质三：字典归属改挂到 mosaic 的 agate 字典（清单字段不符）。
        shutil.copytree(spare, bad_dictref)
        good_manifest = _manifest(spare)
        umber_digest = good_manifest['shelves']['ribbon']['pages'][0]['dictionary']
        agate_digest = next(p['dictionary'] for p in good_manifest['shelves']['mosaic']['pages']
                           if p['dictionary'])
        dictref_manifest = _manifest(bad_dictref)
        dictref_manifest['shelves']['ribbon']['pages'][0]['dictionary'] = agate_digest
        (bad_dictref / 'shelves.json').write_text(json.dumps(dictref_manifest, indent=2))
        # 负向介质四：清单不变但 ribbon 声明的 umber 字典文件被抽走（归属不相符）。
        shutil.copytree(spare, bad_dictfile)
        (bad_dictfile / f'{umber_digest}.dict').unlink()

        with subprocess.Popen([sys.executable, '-m', 'marlwindow', '--archive', str(live), '--port', '0'],
                              stdout=subprocess.PIPE, text=True) as node:
            try:
                address = json.loads(node.stdout.readline())
                client = Client(f"http://127.0.0.1:{address['port']}")

                declared = {name: {page['number']: page['sha256']
                                   for page in client.data(f'/api/shelves/{name}')['pages']}
                            for name in ('mosaic', 'kiln', 'ribbon')}
                ground = {n: sha256(demo_bytes('ribbon', n, RIBBON_SIZE)).hexdigest()
                          for n in range(8)}
                assert declared['ribbon'] == ground, '原清单摘要与确定性演示正文不一致'

                # 1) 值班现场：ribbon/0 422，邻页 ribbon/1 与其他卷正常。
                incident0 = client.page('ribbon', 0)
                incident1 = client.page('ribbon', 1)
                mosaic_ok = client.page('mosaic', 0)
                kiln_ok = client.page('kiln', 0)
                assert incident0['status'] == 422, incident0
                assert incident1['status'] == 200 and incident1['digest'] == declared['ribbon'][1]
                assert mosaic_ok['status'] == 200 and mosaic_ok['digest'] == declared['mosaic'][0]
                assert kiln_ok['status'] == 200 and kiln_ok['digest'] == declared['kiln'][0]
                before_state = client.data('/api/state')
                instance_before = before_state['process']['instance']
                pid_before = before_state['process']['pid']
                boot_ribbon = next(s for s in client.data('/api/sources')['shelves']
                                   if s['name'] == 'ribbon')
                boot_id = boot_ribbon['source_id']
                boot_root = boot_ribbon['root']
                assert boot_ribbon['generation'] == 1 and boot_root == str(live.resolve())
                evidence['incident'] = {
                    'ribbon0_status': incident0['status'], 'ribbon1_status': incident1['status'],
                    'ribbon1_ms': incident1['ms'], 'mosaic0_status': mosaic_ok['status'],
                    'kiln0_status': kiln_ok['status'], 'boot_source_id': boot_id}

                # 2) 换源期间保留已入场读，并穿插 mosaic/kiln 读取。
                client.profile(workers=10, queue=64, wait_ms=2000,
                               read_gap_ms=160, resident_bytes=0)
                with ThreadPoolExecutor(max_workers=10) as pool:
                    preserved = pool.submit(client.page, 'ribbon', 1)
                    inter_futures = [pool.submit(client.page, shelf, page)
                                     for shelf, page in INTERLEAVE_PAGES]
                    client.observe(lambda state: state['gate']['active'] >= 3, timeout=3)
                    switch_code, _, switch_body, switch_ms = client.call(
                        '/api/shelves/ribbon/source', body={'path': str(spare)})
                    switch_result = json.loads(switch_body)
                    preserved_result = preserved.result(timeout=15)
                    inter_results = [future.result(timeout=15) for future in inter_futures]

                assert switch_code == 200, (switch_code, switch_body)
                assert preserved_result['status'] == 200
                assert preserved_result['digest'] == declared['ribbon'][1] == ground[1]
                assert preserved_result['source_id'] == boot_id, '在途读必须钉在旧来源上终结'
                inter_ok = True
                inter_sources = set()
                for (shelf, page), item in zip(INTERLEAVE_PAGES, inter_results):
                    if item['status'] != 200 or item['digest'] != declared[shelf][page]:
                        inter_ok = False
                    inter_sources.add(item['source_id'])
                    assert item['source_id'] == boot_id, f'{shelf}/{page} 不应被换源波及'
                assert inter_ok and len(inter_results) == len(INTERLEAVE_PAGES)

                src = switch_result['source']
                spare_id = src['source_id']
                assert switch_result['shelf'] == 'ribbon' and switch_result['generation'] == 2
                assert src['root'] == str(spare.resolve())
                assert src['manifest_sha256'] == sha256((spare / 'shelves.json').read_bytes()).hexdigest()
                assert src['pack']['sha256'] == _file_sha256(spare / 'ribbon.pack')
                assert src['verified_pages'] == list(range(8))
                assert switch_result['previous']['source_id'] == boot_id

                after_switch = client.data('/api/state')
                sources_now = {item['name']: item for item in after_switch['sources']['shelves']}
                assert sources_now['ribbon']['generation'] == 2
                assert sources_now['ribbon']['source_id'] == spare_id
                assert sources_now['ribbon']['root'] == str(spare.resolve())
                assert sources_now['mosaic']['generation'] == 1
                assert sources_now['mosaic']['source_id'] == boot_id
                assert sources_now['kiln']['generation'] == 1
                assert sources_now['kiln']['source_id'] == boot_id
                assert after_switch['process']['instance'] == instance_before
                switch_events = [event for event in client.data('/api/events?limit=256')['events']
                                if event.get('stage') == 'source_switch']
                assert any(event.get('outcome') == 'switched' and event.get('source_id') == spare_id
                           and event.get('pack_sha256') == src['pack']['sha256']
                           and event.get('verified_pages') == list(range(8))
                           for event in switch_events)
                evidence['switch'] = {
                    'status': switch_code, 'generation': switch_result['generation'],
                    'source_id': spare_id, 'root': src['root'],
                    'manifest_sha256': src['manifest_sha256'], 'pack_sha256': src['pack']['sha256'],
                    'pack_bytes': src['pack']['bytes'], 'verified_pages': src['verified_pages'],
                    'elapsed_ms': switch_ms}
                evidence['preservation'] = {
                    'preserved_ribbon1_status': preserved_result['status'],
                    'preserved_ribbon1_source': preserved_result['source_id'],
                    'preserved_ribbon1_ms': preserved_result['ms'],
                    'interleaved_reads': len(inter_results), 'interleaved_all_ok': inter_ok,
                    'interleaved_sources': sorted(inter_sources)}

                # 3) 目标复演环境：42ms 冷读间隔、驻留关闭、12 路并发。
                profile = client.profile(workers=12, queue=32, wait_ms=1000,
                                         read_gap_ms=42, resident_bytes=0)
                assert profile['profile'] == {'workers': 12, 'queue': 32, 'wait_ms': 1000,
                                              'read_gap_ms': 42, 'resident_bytes': 0}

                # 换源后冷读 ribbon/0 与全部邻页：正文必须与原清单摘要逐页一致。
                cold_pages = []
                for number in range(8):
                    item = client.page('ribbon', number)
                    assert item['status'] == 200, item
                    assert item['digest'] == declared['ribbon'][number] == ground[number]
                    assert item['residency'] == 'expanded', item
                    assert item['source_id'] == spare_id
                    cold_pages.append({'page': number, 'ms': item['ms'],
                                       'residency': item['residency']})
                range_code, range_headers, range_body, _ = client.call(
                    '/api/pages/ribbon/0', headers={'Range': 'bytes=0-31'})
                assert range_code == 206
                assert range_headers['X-Page-SHA256'] == declared['ribbon'][0]
                assert range_body == demo_bytes('ribbon', 0, RIBBON_SIZE)[:32]
                prepare_events = [event for event in client.data('/api/events?limit=256')['events']
                                  if event.get('stage') == 'prepare'
                                  and event.get('shelf') == 'ribbon'
                                  and event.get('source_generation') == 2]
                assert len(prepare_events) >= 8

                # 接续后的 12 路读取（屏障齐发），两轮都必须满足 p95 <= 300ms。
                perf_reports = []
                for wave_index in range(2):
                    results = wave(client, PERF_PAGES)
                    for (shelf, number), item in zip(PERF_PAGES, results):
                        assert item['status'] == 200, (wave_index, shelf, number, item)
                        assert item['digest'] == declared[shelf][number]
                        assert item['residency'] == 'expanded'
                        assert item['source_id'] == spare_id
                    report = summary(results)
                    assert report['p95_ms'] <= 300, {'wave': wave_index, 'report': report}
                    report['wave'] = wave_index
                    perf_reports.append(report)
                evidence['cold_pages'] = cold_pages
                evidence['range_prefix_ok'] = True
                evidence['perf_12'] = perf_reports

                # 3b) 驻留开启且卷内已有命中页时再次换源：该卷缓存必须同步淘汰，
                # 换后首读重新走冷验；其他卷驻留不受影响。
                client.profile(workers=4, queue=32, wait_ms=1000,
                               read_gap_ms=0, resident_bytes=64 * 1024 * 1024)
                warm_first = client.page('ribbon', 0)
                warm_second = client.page('ribbon', 0)
                assert warm_first['status'] == 200 and warm_first['residency'] == 'expanded'
                assert warm_second['status'] == 200 and warm_second['residency'] == 'hit'
                mosaic_warm = client.page('mosaic', 0)
                assert mosaic_warm['residency'] == 'expanded'
                re_code, _, re_body, re_ms = client.call(
                    '/api/shelves/ribbon/source', body={'path': str(spare)})
                re_result = json.loads(re_body)
                assert re_code == 200, (re_code, re_body)
                assert re_result['generation'] == 3
                assert re_result['source']['source_id'] == spare_id
                after_evict = client.page('ribbon', 0)
                assert after_evict['status'] == 200
                assert after_evict['digest'] == declared['ribbon'][0]
                assert after_evict['residency'] == 'expanded'
                assert after_evict['source_generation'] == '3'
                mosaic_after = client.page('mosaic', 0)
                assert mosaic_after['residency'] == 'hit', '其他卷驻留不应被换源淘汰'
                switched_events = [event for event in client.data('/api/events?limit=256')['events']
                                   if event.get('stage') == 'source_switch'
                                   and event.get('outcome') == 'switched']
                latest_switch = switched_events[-1]
                assert latest_switch['generation'] == 3 and latest_switch['resident_evicted'] >= 1
                evidence['residency_switch'] = {
                    'ribbon_before': [warm_first['residency'], warm_second['residency']],
                    'ribbon_after_reswitch': after_evict['residency'],
                    'mosaic_kept_hot': mosaic_after['residency'] == 'hit',
                    'resident_evicted_event': latest_switch['resident_evicted'],
                    'reswitch_ms': re_ms}

                # 4) 负向备用介质：全部拒绝上线，当前好来源始终有效。
                def reject_case(label, path, *, alias=False):
                    before = {item['name']: (item['generation'], item['source_id'])
                              for item in client.data('/api/sources')['shelves']}
                    if alias:
                        code, _, payload, _ = client.call(
                            '/api/source/switch', body={'shelf': 'ribbon', 'path': str(path)})
                    else:
                        code, _, payload, _ = client.call(
                            '/api/shelves/ribbon/source', body={'path': str(path)})
                    error = json.loads(payload)
                    assert code >= 400, (label, code, payload)
                    ribbon_now = next(item for item in client.data('/api/sources')['shelves']
                                      if item['name'] == 'ribbon')
                    assert (ribbon_now['generation'], ribbon_now['source_id']) == before['ribbon']
                    still_good = client.page('ribbon', 0)
                    assert still_good['status'] == 200
                    assert still_good['digest'] == declared['ribbon'][0]
                    assert still_good['source_id'] == spare_id
                    other = client.page('mosaic', 0)
                    assert other['status'] == 200 and other['source_id'] == boot_id
                    details = error.get('details') or {}
                    return {'case': label, 'status': code, 'error': error.get('error'),
                            'reason': details.get('reason'), 'page': details.get('page')}

                negatives = [
                    reject_case('corrupted-chunk', bad_chunk),
                    reject_case('manifest-mismatch', bad_manifest),
                    reject_case('dictionary-reference-mismatch', bad_dictref, alias=True),
                    reject_case('dictionary-file-missing', bad_dictfile),
                    reject_case('missing-path', base / 'no-such-medium'),
                ]
                assert negatives[0]['status'] == 422
                assert negatives[0]['error'] == 'source_page_unverified'
                assert negatives[0]['page'] == 5
                assert negatives[1]['status'] == 409 and negatives[1]['error'] == 'source_identity_mismatch'
                assert negatives[2]['status'] == 409 and negatives[2]['error'] == 'source_identity_mismatch'
                assert negatives[3]['status'] == 400 and negatives[3]['error'] == 'source_medium_invalid'
                evidence['negatives'] = negatives

                # 5) 原进程实例不变，计数与轨迹完整。
                final_state = client.data('/api/state')
                assert final_state['process']['pid'] == pid_before
                assert final_state['process']['instance'] == instance_before
                totals = final_state['totals']
                assert totals.get('switched') == 2
                assert totals.get('source_page_unverified') == 1
                assert totals.get('source_identity_mismatch', 0) >= 2
                assert totals.get('source_medium_invalid', 0) >= 2
                evidence['instance'] = {'pid': pid_before, 'instance': instance_before,
                                        'unchanged': True}
                evidence['totals'] = {key: totals[key] for key in sorted(totals)}
                return evidence
            finally:
                node.terminate()
                node.wait(timeout=5)


WORKFLOWS['source-switch'] = source_switch_scenario


def main():
    parser = argparse.ArgumentParser(description='端到端复演垩窗已支持的生产操作')
    parser.add_argument('workflow', choices=[*WORKFLOWS, 'all'])
    args = parser.parse_args()
    for name, workflow in WORKFLOWS.items():
        if args.workflow not in (name, 'all'):
            continue
        if name == 'source-switch':
            print(json.dumps({'workflow': name, **source_switch_scenario()}, ensure_ascii=False))
            continue
        with local_node(damaged=name == 'damaged-media') as client:
            print(json.dumps({'workflow': name, **workflow(client)}, ensure_ascii=False))


if __name__ == '__main__':
    main()
