"""Run bounded production workflows against a disposable local server."""
import argparse
import base64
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
from examples.recovery import apply_order, dumps, order_reference, verify_order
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


def start_node(directory):
    node = subprocess.Popen([sys.executable, '-m', 'marlwindow', '--archive', directory,
                             '--port', '0'], stdout=subprocess.PIPE, text=True)
    address = json.loads(node.stdout.readline())
    return node, Client(f"http://127.0.0.1:{address['port']}")


def stop_node(node):
    node.terminate()
    node.wait(timeout=5)


def assert_raises(exc_type, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except exc_type:
        return
    raise AssertionError(f'应当抛出 {exc_type.__name__}')


def _recovery_layout(client):
    pages = {item['number']: item for item in client.data('/api/shelves/mosaic')['pages']}
    p2, p4 = pages[2], pages[4]
    hole_start = p2['logical'] + p2['size']
    assert p4['logical'] - hole_start == 16384
    # 跨空洞又跨两条页界的绝对区间：起于页 2，止于页 4。
    start = p2['logical'] + p2['size'] - 7456          # 140000
    end = p4['logical'] + 12288                        # 176128
    split = p4['logical'] + 4096                       # 后侧授权只放一半
    return p2, p4, hole_start, start, end, split


def _recovery_order(client, interval, permits):
    code, _, content, _ = client.call('/api/recovery/mosaic',
                                      {'shelf_interval': interval, 'authorize': permits})
    assert code == 200, content.decode()
    return json.loads(content)


def _page_logical(client, number):
    pages = client.data('/api/shelves/mosaic')['pages']
    return next(item['logical'] for item in pages if item['number'] == number)


def _range_crosscheck(client, segment):
    """用既有单页 Range 入口独立核对稀疏恢复段的正文与整页摘要。"""
    length = segment['end'] - segment['start']
    rel_start = segment['start'] - _page_logical(client, segment['page'])
    status, fields, data, _ = client.call(
        f"/api/pages/mosaic/{segment['page']}",
        headers={'Range': f'bytes={rel_start}-{rel_start + length - 1}'})
    assert status == 206 and fields.get('X-Page-SHA256') == segment['page_sha256']
    assert sha256(data).hexdigest() == segment['sha256']
    assert base64.b64decode(segment['data_b64'], validate=True) == data


def _prepare_target(target, start, end):
    extent = 327680
    target = Path(target)
    with target.open('wb') as stream:
        stream.truncate(extent)
        stream.seek(0)
        stream.write(b'\xa5' * extent)                 # 整体旧字节
        stream.seek(start)
        stream.write(b'\x5a' * (end - start))          # 区间内换一种旧字节
        stream.seek(start + 1024)
        stream.write(b'\x00' * 512)                    # 前侧一段实测零（真实字节，不是空洞）
        stream.flush()


def sparse_recovery(_unused_client):
    with TemporaryDirectory(prefix='marlwindow-sparse-') as directory:
        create(directory)
        root = Path(directory)
        target = root / 'target.bin'
        node, client = start_node(directory)
        try:
            return _sparse_recovery(node, client, root, target)
        finally:
            stop_node(node)


def _sparse_recovery(node, client, root, target):
    p2, p4, hole_start, start, end, split = _recovery_layout(client)
    interval = {'start': start, 'end': end}
    p2_bytes = demo_bytes('mosaic', 2, p2['size'])
    p4_bytes = demo_bytes('mosaic', 4, p4['size'])
    zero_lo, zero_hi = start + 1024, start + 1536
    old_a5, old_5a = b'\xa5', b'\x5a'

    # 第一阶段：两侧都授权，目标文件先填不同旧字节，前侧放一段实测零。
    _prepare_target(target, start, end)
    token_a = 'grant-A-两侧'
    order_a = _recovery_order(client, interval, [
        {'start': start, 'end': hole_start, 'token': token_a},
        {'start': p4['logical'], 'end': split, 'token': token_a}])
    assert order_a['shelf_interval'] == interval
    assert order_a['holes'] == [{'start': hole_start, 'end': p4['logical']}]
    assert order_a['unverified'] == []
    assert order_a['unauthorized'] == [{'start': split, 'end': end}]
    segments_a = verify_order(order_a, expected_shelf='mosaic',
                              expected_interval=interval, expected_token=token_a)
    assert len(segments_a) == 2
    for item in order_a['segments']:
        _range_crosscheck(client, item)
    front = order_a['segments'][0]
    assert front['start'] == start and front['end'] == hole_start
    back = order_a['segments'][1]
    assert back['start'] == p4['logical'] and back['end'] == split
    written_a = apply_order(order_a, target, shelf='mosaic',
                            interval=interval, token=token_a)
    assert written_a == (hole_start - start) + (split - p4['logical'])
    raw = target.read_bytes()
    # 合法两侧准确落位，含“实测零”区段恢复成真实页内容（非零、非空洞）。
    assert raw[start:hole_start] == p2_bytes[start - p2['logical']:]
    assert raw[p4['logical']:split] == p4_bytes[:split - p4['logical']]
    assert raw[zero_lo:zero_hi] != b'\x00' * 512
    assert raw[zero_lo:zero_hi] == p2_bytes[zero_lo - p2['logical']:
                                            zero_hi - p2['logical']]
    # 空洞与未授权位置保留各自的旧字节，没有填零。
    assert raw[hole_start:p4['logical']] == old_5a * 16384
    assert raw[split:end] == old_5a * (end - split)
    assert raw[start - 1:start] == old_a5 and raw[end:end + 1] == old_a5
    reference_a = order_reference(order_a)
    dumps(order_a)  # 恢复单可独立存档

    # 第二阶段：损坏后侧页 4 的压缩片后重启，前侧仍可恢复，后侧不得送出伪成功正文。
    stop_node(node)
    manifest = json.loads((root / 'shelves.json').read_text())
    p4_offset = next(item['offset'] for item
                     in manifest['shelves']['mosaic']['pages'] if item['number'] == 4)
    with (root / 'mosaic.pack').open('r+b') as stream:
        stream.seek(p4_offset)
        flipped = stream.read(1)
        stream.seek(p4_offset)
        stream.write(bytes([flipped[0] ^ 0xff]))
    node, client = start_node(str(root))
    try:
        assert client.page('mosaic', 4)['status'] == 422
        assert client.page('mosaic', 2)['status'] == 200
        _prepare_target(target, start, end)
        order_b = _recovery_order(client, interval, [
            {'start': start, 'end': hole_start, 'token': token_a},
            {'start': p4['logical'], 'end': split, 'token': token_a}])
        assert order_b['order_id'] != order_a['order_id']
        assert [item['start'] for item in order_b['segments']] == [start]
        assert order_b['segments'][0]['end'] == hole_start
        assert order_b['unverified'] == [{'start': p4['logical'], 'end': end}]
        assert order_b['holes'] == [{'start': hole_start, 'end': p4['logical']}]
        assert order_b['unauthorized'] == []
        verify_order(order_b, expected_shelf='mosaic', expected_interval=interval,
                     expected_token=token_a)
        written_b = apply_order(order_b, target, shelf='mosaic',
                                interval=interval, token=token_a)
        assert written_b == hole_start - start
        raw = target.read_bytes()
        assert raw[start:hole_start] == p2_bytes[start - p2['logical']:]
        assert raw[hole_start:end] == old_5a * (end - hole_start)
        assert all(item['start'] < p4['logical'] for item in order_b['segments'])
        assert not any(item['page'] == 4 for item in order_b['segments'])

        # 第三阶段：换一份新的目标授权，旧恢复单不能作为这次的写入依据。
        token_c = 'grant-C-新授权'
        order_c = _recovery_order(client, interval, [
            {'start': start, 'end': hole_start, 'token': token_c}])
        assert_raises(ValueError, apply_order, order_a, target,
                      shelf='mosaic', interval=interval, token=token_c)
        assert_raises(ValueError, apply_order, order_b, target,
                      shelf='mosaic', interval=interval, token=token_c)
        assert_raises(ValueError, verify_order, order_c, expected_shelf='mosaic',
                      expected_interval=interval, expected_token=token_a)
        before = target.read_bytes()
        written_c = apply_order(order_c, target, shelf='mosaic',
                                interval=interval, token=token_c)
        after = target.read_bytes()
        assert written_c == hole_start - start
        assert before[hole_start:] == after[hole_start:]
        assert after[start:hole_start] == p2_bytes[start - p2['logical']:]
        assert reference_a['digest'] != order_c['digest']

        # 第四阶段：8 路 kiln 正常读陪跑，服务不中断且收齐后摘要正确。
        instance_before = client.data('/api/state')['process']['instance']
        declared = {p['number']: p['sha256']
                    for p in client.data('/api/shelves/kiln')['pages']}

        def kiln_read(n):
            item = client.page('kiln', n)
            assert item['status'] == 200 and item['digest'] == declared[n]
            return item

        with ThreadPoolExecutor(max_workers=9) as pool:
            readers = [pool.submit(kiln_read, n % 12) for n in range(8)]
            concurrent = pool.submit(_recovery_order, client, interval,
                                     [{'start': start, 'end': hole_start,
                                       'token': 'grant-D-陪跑'}])
            receipts = [item.result() for item in readers]
            order_d = concurrent.result()
        instance_after = client.data('/api/state')['process']['instance']
        assert instance_before == instance_after
        verify_order(order_d, expected_shelf='mosaic', expected_interval=interval,
                     expected_token='grant-D-陪跑')
        state = client.data('/api/state')
        return {'interval': interval, 'hole': [hole_start, p4['logical']],
                'phase1_segments': len(segments_a), 'phase1_written': written_a,
                'phase2_segments': len(order_b['segments']),
                'phase2_unverified': order_b['unverified'], 'phase2_written': written_b,
                'phase3_written': written_c,
                'kiln': summary(receipts), 'instance': instance_after,
                'totals': state['totals']}
    finally:
        stop_node(node)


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
             'observations': observations, 'damaged-media': media, 'disconnect': disconnect,
             'web': web, 'sparse-recovery': sparse_recovery}


def main():
    parser = argparse.ArgumentParser(description='端到端复演垩窗已支持的生产操作')
    parser.add_argument('workflow', choices=[*WORKFLOWS, 'all'])
    args = parser.parse_args()
    for name, workflow in WORKFLOWS.items():
        if args.workflow not in (name, 'all'):
            continue
        if name == 'sparse-recovery':
            # 该复演需要重启进程和改写介质，自行管理临时节点。
            print(json.dumps({'workflow': name, **workflow(None)}, ensure_ascii=False))
            continue
        with local_node(damaged=name == 'damaged-media') as client:
            print(json.dumps({'workflow': name, **workflow(client)}, ensure_ascii=False))


if __name__ == '__main__':
    main()
