"""ribbon 慢现场复现、在线调档对照与复原的一体化探针。

用法（服务已在运行时）：
    python3 -m investigation.probe all --url http://127.0.0.1:8063 --out investigation/runs

阶段：
  1. 发布值班基线：workers=2, queue=32, wait_ms=1000, read_gap_ms=42, resident_bytes=0
  2. 现场 A：六路屏障并发取六个不同冷页，逐请求记录客户端收齐耗时
  3. 现场 B：一条原始 socket 连接，收到响应头后暂停 85 ms 再排空正文
  4. 调档（可逆）：workers 2 -> 6（其余不变），同负载重放 A、B
  5. 在线复原回基线代次，同进程验证正常读不中断
所有明文均按 /api/shelves 清单 SHA-256 核对。
"""
import argparse
import json
import socket
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
from threading import Barrier, Event
from time import monotonic, sleep
from urllib.parse import urlsplit

from examples.client import Client

BASELINE = {'workers': 2, 'queue': 32, 'wait_ms': 1000, 'read_gap_ms': 42, 'resident_bytes': 0}
TUNED = {**BASELINE, 'workers': 6}
PAUSE_MS = 85
RIBBON_PAGES = list(range(8))


def now_ms():
    return round(monotonic() * 1000, 2)


def percentile(values, pct):
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, round(len(ordered) * pct) - 1))
    return ordered[index]


def publish(client, profile):
    gate = client.data('/api/state')['gate']
    return client.data('/api/profile/publish',
                       {'expected': gate['edition'], 'profile': profile})


def event_index(client):
    """按 X-Read-Id 索引最近的 prepare/send 事件，两阶段分开保留，避免字段互相覆盖。"""
    rows = client.data('/api/events?limit=256')['events']
    linked = {}
    for row in rows:
        rid = row.get('request')
        if rid is None:
            continue
        bucket = linked.setdefault(rid, {})
        if row.get('stage') == 'prepare':
            bucket['prepare'] = row
        elif row.get('stage') == 'send':
            bucket['send'] = row
        else:
            bucket.setdefault('other', []).append(row)
    return linked


def stage_fields(linked, rid):
    bucket = linked.get(int(rid)) or {}
    prepare = bucket.get('prepare', {})
    send = bucket.get('send', {})
    return {
        'queue_ms': prepare.get('queue_ms'), 'read_ms': prepare.get('read_ms'),
        'expand_ms': prepare.get('expand_ms'),
        'prepare_elapsed_ms': prepare.get('elapsed_ms'),
        'prepare_outcome': prepare.get('outcome'),
        'send_elapsed_ms': send.get('elapsed_ms'),
        'send_outcome': send.get('outcome'),
        'send_bytes': send.get('bytes'),
        'edition': prepare.get('edition', send.get('edition')),
    }


@dataclass
class SlowRead:
    status: int
    digest: str
    declared: str
    size: int
    t0: float
    header_ms: float
    first_byte_ms: float
    resume_ms: float
    complete_ms: float
    send_event_ms: float
    prepare_event: dict


def slow_paused_read(host, port, shelf, page, declared, pause_ms):
    """现场 B：裸 socket 发请求，响应头到达后暂停 pause_ms，再逐段排空。"""
    t0 = monotonic()
    with socket.create_connection((host, port), timeout=6) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 * 1024)
        sock.settimeout(6)
        sock.sendall(f'GET /api/pages/{shelf}/{page} HTTP/1.1\r\nHost: desk\r\nConnection: close\r\n\r\n'.encode())
        chunks = []
        # 读到响应头结束
        buffer = b''
        while b'\r\n\r\n' not in buffer:
            part = sock.recv(4096)
            if not part:
                break
            buffer += part
        header_at = monotonic()
        head, _, leftover = buffer.partition(b'\r\n\r\n')
        status_line = head.split(b'\r\n', 1)[0].decode()
        status = int(status_line.split()[1])
        header = head.decode(errors='replace')
        read_id = None
        for line in head.split(b'\r\n'):
            if line.lower().startswith(b'x-read-id:'):
                read_id = line.split(b':', 1)[1].strip().decode()
        chunks.append(leftover)
        first_byte_at = header_at if leftover else None
        sleep(pause_ms / 1000)
        resume_at = monotonic()
        while True:
            part = sock.recv(65536)
            if not part:
                break
            if first_byte_at is None:
                first_byte_at = monotonic()
            chunks.append(part)
        complete_at = monotonic()
    body = b''.join(chunks)
    return {
        'status': status,
        'read_id': int(read_id) if read_id else None,
        'header_present': 'X-Page-SHA256' in header and 'X-Residency' in header,
        'size': len(body),
        'digest_ok': sha256(body).hexdigest() == declared,
        'digest': sha256(body).hexdigest(),
        'declared': declared,
        'client_ms': {
            'to_response_header': round((header_at - t0) * 1000, 2),
            'pause': pause_ms,
            'resume_to_complete': round((complete_at - resume_at) * 1000, 2),
            'total_to_complete': round((complete_at - t0) * 1000, 2),
            'first_body_byte': round(((first_byte_at or header_at) - t0) * 1000, 2),
        },
    }


def concurrent_wave(client, pages, declared):
    """现场 A：屏障并发，六个线程同时发不同页请求。"""
    barrier = Barrier(len(pages))
    t0 = monotonic()

    def one(page):
        barrier.wait(timeout=5)
        item = client.page('ribbon', page)
        item['page'] = page
        item['t_relative_ms'] = round((monotonic() - t0) * 1000, 2)
        item['digest_ok'] = item['digest'] == declared[page]
        return item

    with ThreadPoolExecutor(max_workers=len(pages)) as pool:
        return list(pool.map(one, pages))


def state_snapshot(client, label):
    snap = client.data('/api/state')
    return {'label': label, 'at_ms': now_ms(), 'gate': snap['gate'],
            'resident': snap['resident'], 'process': snap['process'], 'totals': snap['totals']}


def normalize_events(results, linked):
    for item in results:
        item['server_events'] = stage_fields(linked, item['request'])
    return results


def run_phase_a(client, declared, waves, pages_per_wave, linked):
    results = []
    for wave in range(waves):
        pages = [(wave * pages_per_wave + i) % 8 for i in range(pages_per_wave)]
        wave_rows = concurrent_wave(client, pages, declared)
        normalize_events(wave_rows, event_index(client))
        for row in wave_rows:
            row['wave'] = wave
        results.extend(wave_rows)
    timings = [item['ms'] for item in results]
    return {
        'requests': len(results),
        'p95_client_ms': percentile(timings, .95),
        'max_client_ms': max(timings),
        'min_client_ms': min(timings),
        'all_digest_ok': all(item['digest_ok'] for item in results),
        'all_status_200': all(item['status'] == 200 for item in results),
        'residency': sorted({item['residency'] for item in results}),
        'requests_detail': results,
    }


def run_phase_b(client, host, port, declared, page, linked):
    record = slow_paused_read(host, port, 'ribbon', page, declared[page], PAUSE_MS)
    record['server_events'] = stage_fields(event_index(client), record['read_id'])
    return record


def continuity_probe(client, stop_event, declared, sink):
    """后台正常读探针：调档/复原期间持续读 ribbon/0，验证同进程不中断。"""
    count = 0
    while not stop_event.is_set():
        item = client.page('ribbon', 0)
        ok = item['status'] == 200 and item['digest'] == declared[0]
        sink.append({'ms': item['ms'], 'ok': ok, 'edition': item['edition'],
                     'residency': item['residency']})
        count += 1
        sleep(0.02)
    return count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['all', 'baseline-only', 'tune-only', 'restore-only'])
    parser.add_argument('--url', default='http://127.0.0.1:8063')
    parser.add_argument('--out', default='investigation/runs')
    parser.add_argument('--waves', type=int, default=2)
    args = parser.parse_args()
    client = Client(args.url)
    host = urlsplit(args.url).hostname
    port = urlsplit(args.url).port
    declared = {p['number']: p['sha256']
                for p in client.data('/api/shelves/ribbon')['pages']}
    import os
    os.makedirs(args.out, exist_ok=True)
    report = {'url': args.url, 'started_at_ms': now_ms(), 'phases': []}

    def snapshot(label):
        report['phases'].append({'state': state_snapshot(client, label)})

    # 1) 值班基线
    edition0 = publish(client, BASELINE)
    snapshot('baseline_published')
    linked = event_index(client)

    # 2) 现场 A（基线）
    phase_a_base = run_phase_a(client, declared, args.waves, 6, linked)
    report['phases'].append({'phase': 'A_concurrent_six', 'profile': 'baseline', **phase_a_base})
    snapshot('after_A_baseline')

    # 3) 现场 B（基线，取一个本波未用的冷页）
    b_page = (args.waves * 6) % 8
    phase_b_base = run_phase_b(client, host, port, declared, b_page, linked)
    report['phases'].append({'phase': 'B_paused_reader', 'profile': 'baseline', 'page': b_page,
                             **phase_b_base})
    snapshot('after_B_baseline')

    if args.command in ('all', 'tune-only'):
        # 4) 可逆在线调档：workers 2 -> 6，调档前后都保持正常读探针
        sink = []
        stop = Event()
        thread = ThreadPoolExecutor(max_workers=1)
        fut = thread.submit(continuity_probe, client, stop, declared, sink)
        sleep(0.15)
        tuned = publish(client, TUNED)
        snapshot('tuned_published')
        sleep(0.15)
        stop.set()
        probed = fut.result()
        thread.shutdown()
        report['phases'].append({'phase': 'continuity_during_tune',
                                 'probe_reads': probed,
                                 'all_ok': all(x['ok'] for x in sink),
                                 'editions_seen': sorted({x['edition'] for x in sink}),
                                 'max_probe_ms': max(x['ms'] for x in sink),
                                 'samples': sink})

        phase_a_tuned = run_phase_a(client, declared, args.waves, 6, event_index(client))
        report['phases'].append({'phase': 'A_concurrent_six', 'profile': 'tuned', **phase_a_tuned})
        snapshot('after_A_tuned')

        b_page2 = (b_page + 1) % 8
        phase_b_tuned = run_phase_b(client, host, port, declared, b_page2, event_index(client))
        report['phases'].append({'phase': 'B_paused_reader', 'profile': 'tuned', 'page': b_page2,
                                 **phase_b_tuned})
        snapshot('after_B_tuned')

        # 5) 在线复原回基线（历史代次），再做一次正常读确认
        gate = client.data('/api/state')['gate']
        baseline_edition = next(h['edition'] for h in gate['history']
                                if h['profile'] == BASELINE)
        restored = client.data('/api/profile/restore',
                               {'expected': gate['edition'], 'target': baseline_edition})
        snapshot('restored')
        normal = client.page('ribbon', 7)
        report['phases'].append({'phase': 'post_restore_normal_read',
                                 'status': normal['status'],
                                 'digest_ok': normal['digest'] == declared[7],
                                 'ms': normal['ms'], 'edition': normal['edition'],
                                 'restored_profile_matches_baseline':
                                     restored['profile'] == BASELINE})
        snapshot('final')

    report['finished_at_ms'] = now_ms()
    stamp = int(monotonic())
    path = f'{args.out}/probe-{stamp}.json'
    with open(path, 'w') as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
    print(path)
    # 控制台摘要
    for phase in report['phases']:
        if phase.get('phase') == 'A_concurrent_six':
            print(f"A/{phase['profile']}: p95={phase['p95_client_ms']}ms max={phase['max_client_ms']}ms "
                  f"digest_ok={phase['all_digest_ok']}")
        if phase.get('phase') == 'B_paused_reader':
            print(f"B/{phase['profile']}: total={phase['client_ms']['total_to_complete']}ms "
                  f"header={phase['client_ms']['to_response_header']}ms "
                  f"resume_to_complete={phase['client_ms']['resume_to_complete']}ms "
                  f"send_event={phase['server_events']['send_elapsed_ms']}ms "
                  f"digest_ok={phase['digest_ok']}")


if __name__ == '__main__':
    main()
