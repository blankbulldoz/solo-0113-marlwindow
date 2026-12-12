"""慢连接终结验收：六条并发慢读的资源释放、逐条核对与应失败对照。

`main` 在同一 Linux 实例内跑两组真实慢读：中止组六条主动断开，完整组六条
读满正文；两组各夹入 12 个普通小页读。逐条核对客户端实收 SHA-256 与服务
发送终结事件（按 X-Read-Id 一一对应），终结后 FD 须在 1 秒内回到各组起点，
小页完整读取 p95 不得超过 60ms。`control` 放置应当失败的对照：六条慢读
留下一条不终结，同时让一条普通连接退出，使进程的发送终结计数与正常结束
相同；验收必须失败并指名未终结的是哪一次慢读，随后关闭遗留连接核对其
实际终态，再以全新一轮证明六条都能正常终结。任一硬性条件不满足即以非零
码退出，失败的一轮不算有效演练。
"""
import argparse
from hashlib import sha256
import json
from math import ceil
import socket
import sys
from threading import Event, Thread
from time import monotonic, sleep

from examples.workflows import local_node

SLOW_SHELF = 'ribbon'
SLOW_PAGES = tuple(range(6))
SMALL_PLAN = tuple(('mosaic', n) for n in (0, 1, 2, 4, 5, 0, 1, 2, 4, 5, 0, 1))
P95_LIMIT_MS = 60
SETTLE_LIMIT_S = 1.0


class SlowRead:
    """一条真实 HTTP/1.0 慢读连接：先取响应头，再细流读取，直到被要求终结。"""

    def __init__(self, client, page, label):
        self.host, self.port = client.host, client.port
        self.page = page
        self.label = label
        self.path = f'/api/pages/{SLOW_SHELF}/{page}'
        self.ready = Event()
        self._release = Event()
        self._abort = Event()
        self.status = None
        self.x_read_id = None
        self.x_page_sha256 = None
        self.content_length = None
        self.received = 0
        self.digest = None
        self.client_outcome = None
        self.server_outcome = None
        self.send_event = None
        self.terminated_at = None
        self.error = None
        self.thread = Thread(target=self._run, daemon=True, name=f'slow-{label}')

    def start(self):
        self.thread.start()

    def finish(self, abort):
        if abort:
            self._abort.set()
        self._release.set()

    def join(self, timeout=15):
        self.thread.join(timeout)
        if self.thread.is_alive() and self.error is None:
            self.error = '连接线程未在期限内退出'

    def _run(self):
        try:
            sock = socket.socket()
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
            sock.settimeout(10)
            sock.connect((self.host, self.port))
            try:
                sock.sendall(f'GET {self.path} HTTP/1.0\r\nHost: {self.host}\r\n\r\n'.encode())
                head = b''
                while b'\r\n\r\n' not in head:
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise RuntimeError('响应头未收满连接即关闭')
                    head += chunk
                raw, body = head.split(b'\r\n\r\n', 1)
                lines = raw.decode('iso-8859-1').split('\r\n')
                self.status = int(lines[0].split()[1])
                fields = {}
                for line in lines[1:]:
                    name, _, value = line.partition(':')
                    fields[name.strip().lower()] = value.strip()
                self.x_read_id = int(fields['x-read-id'])
                self.x_page_sha256 = fields.get('x-page-sha256')
                self.content_length = int(fields['content-length'])
                self.ready.set()
                while not self._release.is_set():
                    try:
                        chunk = sock.recv(4096)
                    except socket.timeout:
                        continue
                    if not chunk:
                        raise RuntimeError('悬着期间服务器提前关闭连接')
                    body += chunk
                    self._release.wait(0.3)
                if self._abort.is_set():
                    self.received = len(body)
                    self.client_outcome = 'aborted'
                    return
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    body += chunk
                self.received = len(body)
                self.digest = sha256(body).hexdigest()
                self.client_outcome = 'completed'
            finally:
                sock.close()
                self.terminated_at = monotonic()
        except Exception as exc:  # 验收需要记录任何客户端故障
            self.error = repr(exc)
            self.ready.set()

    def report(self):
        return {'label': self.label, 'path': self.path, 'x_read_id': self.x_read_id,
                'status': self.status, 'content_length': self.content_length,
                'received': self.received, 'sha256': self.digest,
                'x_page_sha256': self.x_page_sha256,
                'client_outcome': self.client_outcome, 'server_outcome': self.server_outcome,
                'terminated': self.terminated_at is not None, 'error': self.error,
                'send_event': self.send_event}


def poll(client, ok, timeout, interval=0.02):
    deadline = monotonic() + timeout
    last = None
    while monotonic() < deadline:
        last = client.data('/api/state')
        if ok(last):
            return last, True
        sleep(interval)
    return last, False


def declared_digests(client):
    result = {}
    for name in ('mosaic', SLOW_SHELF):
        result[name] = {p['number']: p['sha256'] for p in client.data(f'/api/shelves/{name}')['pages']}
    return result


def open_slow_six(client):
    slow = [SlowRead(client, page, f'S{i + 1}') for i, page in enumerate(SLOW_PAGES)]
    for conn in slow:
        conn.start()
    for conn in slow:
        conn.ready.wait(10)
    return slow


def check_pending(client, slow, base, failures, tag):
    want_fds = base['fds'] + len(slow)
    want_threads = base['threads'] + len(slow)
    found, ok = poll(client, lambda st: st['process']['fds'] == want_fds
                     and st['process']['threads'] == want_threads, 3)
    if not ok:
        got = (found or {}).get('process', {})
        failures.append({'check': 'pending', 'x_read_id': None,
                         'message': f'{tag}：未能建立六条同时悬着的连接（期望 fds={want_fds}/threads={want_threads}，'
                                    f'最后观测 fds={got.get("fds")}/threads={got.get("threads")}）'})
        return None
    events = client.data('/api/events?limit=256')['events']
    ids = {c.x_read_id for c in slow}
    early = sorted(e['request'] for e in events if e['stage'] == 'send' and e['request'] in ids)
    if early:
        failures.append({'check': 'pending', 'x_read_id': early[0],
                         'message': f'{tag}：悬着期间已出现发送终结事件 {early}'})
    prepared = {e['request'] for e in events if e['stage'] == 'prepare' and e['request'] in ids}
    if prepared != ids:
        failures.append({'check': 'pending', 'x_read_id': None,
                         'message': f'{tag}：六条慢读的还原事件不齐，缺少 {sorted(ids - prepared)}'})
    return found


def run_small_reads(client, digests, failures, tag):
    items = []
    for shelf, page in SMALL_PLAN:
        item = client.page(shelf, page)
        ok = item['status'] == 200 and item['digest'] == digests[shelf][page]
        items.append({'page': f'{shelf}/{page}', 'ms': item['ms'], 'x_read_id': int(item['request']),
                      'status': item['status'], 'digest_ok': ok})
        if not ok:
            failures.append({'check': 'small_page', 'x_read_id': items[-1]['x_read_id'],
                             'message': f'{tag}：普通小页 {shelf}/{page} 实收不符：'
                                        f'status={item["status"]} digest_ok={ok}'})
    elapsed = sorted(i['ms'] for i in items)
    p95 = elapsed[ceil(len(elapsed) * .95) - 1]
    if p95 > P95_LIMIT_MS:
        failures.append({'check': 'p95', 'x_read_id': None,
                         'message': f'{tag}：普通小页完整读取 p95 {p95}ms 超过 {P95_LIMIT_MS}ms'})
    return items, p95


def wait_settle(client, base, since, failures, unterminated, tag):
    deadline = since + SETTLE_LIMIT_S
    last = client.data('/api/state')
    while True:
        proc = last['process']
        if proc['fds'] == base['fds'] and proc['threads'] == base['threads']:
            return round((monotonic() - since) * 1000, 2), last
        if monotonic() >= deadline:
            named = '、'.join(str(c.x_read_id) for c in unterminated) or '无'
            failures.append({'check': 'fd_settle',
                             'x_read_id': unterminated[0].x_read_id if len(unterminated) == 1 else None,
                             'message': f'{tag}：终结后 {SETTLE_LIMIT_S}s 内 FD 未回到起点'
                                        f'（基线 fds={base["fds"]}/threads={base["threads"]}，'
                                        f'当前 fds={proc["fds"]}/threads={proc["threads"]}）；'
                                        f'未终结慢读 X-Read-Id：{named}'})
            return None, last
        sleep(0.02)
        last = client.data('/api/state')


def match_send_events(client, slow, small, mode, totals_before, failures, tag):
    events = client.data('/api/events?limit=256')['events']
    by_id = {e['request']: e for e in events if e['stage'] == 'send'}
    want = 'send_aborted' if mode == 'abort' else 'sent'
    for conn in slow:
        ev = by_id.get(conn.x_read_id)
        conn.send_event = ev
        conn.server_outcome = ev['outcome'] if ev else None
        if ev is None:
            failures.append({'check': 'send_event', 'x_read_id': conn.x_read_id,
                             'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}，{conn.path}）'
                                        f'缺少服务发送终结事件'})
        elif ev['outcome'] != want:
            failures.append({'check': 'send_event', 'x_read_id': conn.x_read_id,
                             'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}）'
                                        f'服务发送终态为 {ev["outcome"]}，期望 {want}'})
        elif want == 'sent' and ev.get('bytes') != conn.content_length:
            failures.append({'check': 'send_event', 'x_read_id': conn.x_read_id,
                             'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}）'
                                        f'发送字节 {ev.get("bytes")} 与声明 {conn.content_length} 不符'})
    for item in small:
        ev = by_id.get(item['x_read_id'])
        if ev is None or ev['outcome'] != 'sent':
            failures.append({'check': 'small_page', 'x_read_id': item['x_read_id'],
                             'message': f'{tag}：普通小页 {item["page"]}（X-Read-Id {item["x_read_id"]}）'
                                        f'缺少 sent 发送事件'})
    after = client.data('/api/state')['totals']
    delta = {key: after.get(key, 0) - totals_before.get(key, 0) for key in ('sent', 'send_aborted')}
    expect = {'sent': len(small) + (0 if mode == 'abort' else len(slow)),
              'send_aborted': len(slow) if mode == 'abort' else 0}
    if delta != expect:
        failures.append({'check': 'totals', 'x_read_id': None,
                         'message': f'{tag}：发送终结计数 {delta} 与期望 {expect} 不符'})
    return delta


def evaluate_termination(client, slow, small, mode, base, totals_before, failures, tag):
    unterminated = [c for c in slow if c.terminated_at is None]
    for conn in slow:
        if conn.error is not None:
            failures.append({'check': 'client', 'x_read_id': conn.x_read_id,
                             'message': f'{tag}：慢读 {conn.label} 客户端故障：{conn.error}'})
    for conn in unterminated:
        failures.append({'check': 'client', 'x_read_id': conn.x_read_id,
                         'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}，{conn.path}）'
                                    f'客户端连接未终结'})
    since = max((c.terminated_at for c in slow if c.terminated_at is not None), default=monotonic())
    settle_ms, last = wait_settle(client, base, since, failures, unterminated, tag)
    delta_fds = last['process']['fds'] - base['fds']
    if delta_fds != len(unterminated):
        failures.append({'check': 'fd_consistency', 'x_read_id': None,
                         'message': f'{tag}：FD 差值 {delta_fds} 与未终结慢读数 {len(unterminated)} 对不上'})
    delta = match_send_events(client, slow, small, mode, totals_before, failures, tag)
    return settle_ms, last, delta


def run_group(client, mode, digests, tag):
    failures = []
    opening = client.data('/api/state')
    proc = opening['process']
    base = {'fds': proc['fds'], 'threads': proc['threads']}
    instance, pid = proc['instance'], proc['pid']
    totals_before = opening['totals']
    slow = open_slow_six(client)
    for conn in slow:
        if conn.error is not None or conn.status != 200:
            failures.append({'check': 'open', 'x_read_id': conn.x_read_id,
                             'message': f'{tag}：慢读 {conn.label} 未能建立：'
                                        f'status={conn.status} error={conn.error}'})
    pending = check_pending(client, slow, base, failures, f'{tag}建立阶段')
    small, p95 = run_small_reads(client, digests, failures, tag)
    check_pending(client, slow, base, failures, f'{tag}小页夹入后')
    for conn in slow:
        conn.finish(abort=mode == 'abort')
    for conn in slow:
        conn.join()
    settle_ms, last, delta = evaluate_termination(client, slow, small, mode, base, totals_before, failures, tag)
    for conn in slow:
        want = digests[SLOW_SHELF][conn.page]
        if conn.x_page_sha256 is not None and conn.x_page_sha256 != want:
            failures.append({'check': 'sha256', 'x_read_id': conn.x_read_id,
                             'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}）'
                                        f'响应头摘要与清单不符'})
        if mode == 'complete':
            if conn.received != conn.content_length:
                failures.append({'check': 'sha256', 'x_read_id': conn.x_read_id,
                                 'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}）'
                                            f'实收 {conn.received} 字节，声明 {conn.content_length}'})
            elif conn.digest != want:
                failures.append({'check': 'sha256', 'x_read_id': conn.x_read_id,
                                 'message': f'{tag}：慢读 {conn.label}（X-Read-Id {conn.x_read_id}）'
                                            f'客户端实收 SHA-256 与清单不符'})
    proc2 = last['process']
    if proc2['instance'] != instance or proc2['pid'] != pid:
        failures.append({'check': 'instance', 'x_read_id': None,
                         'message': f'{tag}：观察期间实例发生变化'})
    return {'round': tag, 'mode': mode, 'instance': instance, 'pid': pid,
            'baseline': base,
            'pending': None if pending is None else {'fds': pending['process']['fds'],
                                                     'threads': pending['process']['threads']},
            'settle_ms': settle_ms,
            'slow': [conn.report() for conn in slow],
            'small': {'count': len(small), 'p95_ms': p95, 'items': small},
            'totals_delta': delta,
            'failures': failures, 'valid': not failures}


def acceptance(client):
    digests = declared_digests(client)
    abort = run_group(client, 'abort', digests, '中止组')
    print(json.dumps(abort, ensure_ascii=False), flush=True)
    complete = run_group(client, 'complete', digests, '完整组')
    print(json.dumps(complete, ensure_ascii=False), flush=True)
    ok = abort['valid'] and complete['valid']
    print(json.dumps({'verdict': 'acceptance', 'ok': ok}, ensure_ascii=False), flush=True)
    return ok


def control(client):
    digests = declared_digests(client)
    opening = client.data('/api/state')
    proc = opening['process']
    base = {'fds': proc['fds'], 'threads': proc['threads']}
    totals_before = opening['totals']
    setup_failures = []
    slow = open_slow_six(client)
    check_pending(client, slow, base, setup_failures, '对照建立阶段')
    if setup_failures or any(c.error or c.status != 200 for c in slow):
        print(json.dumps({'round': '对照', 'setup_failures': setup_failures,
                          'conn_errors': [c.error for c in slow]}, ensure_ascii=False), flush=True)
        return False
    held = slow[-1]
    normal = client.page('mosaic', 0)
    normal_ok = normal['status'] == 200 and normal['digest'] == digests['mosaic'][0]
    normal_id = int(normal['request'])
    for conn in slow[:-1]:
        conn.finish(abort=True)
    for conn in slow[:-1]:
        conn.join()
    poll(client, lambda st: st['totals'].get('send_aborted', 0) - totals_before.get('send_aborted', 0) == 5, 3)
    rigged_failures = []
    small = [{'page': 'mosaic/0', 'x_read_id': normal_id, 'ms': normal['ms'],
              'status': normal['status'], 'digest_ok': normal_ok}]
    settle_ms, _, delta = evaluate_termination(client, slow, small, 'abort', base,
                                               totals_before, rigged_failures, '对照')
    named = sorted({f['x_read_id'] for f in rigged_failures if f.get('x_read_id') is not None})
    send_terminations = delta['sent'] + delta['send_aborted']
    rigged = {'round': '对照（应当失败）', 'mode': 'abort', 'baseline': base,
              'held_x_read_id': held.x_read_id,
              'normal_exit': {'page': 'mosaic/0', 'x_read_id': normal_id, 'digest_ok': normal_ok},
              'count_view': {'send_terminations': send_terminations, 'expected_slow_terminations': 6,
                             'would_pass_by_count': send_terminations == 6},
              'named_unterminated': named, 'settle_ms': settle_ms, 'totals_delta': delta,
              'failures': rigged_failures, 'rejected': bool(rigged_failures)}
    print(json.dumps(rigged, ensure_ascii=False), flush=True)
    held.finish(abort=True)
    held.join()
    cleanup_failures = []
    held_event = None
    deadline = monotonic() + 3
    while monotonic() < deadline and held_event is None:
        for e in client.data('/api/events?limit=256')['events']:
            if e['stage'] == 'send' and e['request'] == held.x_read_id:
                held_event = e
                break
        if held_event is None:
            sleep(0.02)
    cleanup_settle, _ = wait_settle(client, base, held.terminated_at or monotonic(),
                                    cleanup_failures, [], '对照清理')
    if held_event is None or held_event['outcome'] != 'send_aborted':
        cleanup_failures.append({'check': 'send_event', 'x_read_id': held.x_read_id,
                                 'message': f'对照清理：遗留慢读（X-Read-Id {held.x_read_id}）'
                                            f'实际终态事件缺失或非 send_aborted'})
    print(json.dumps({'round': '对照清理', 'x_read_id': held.x_read_id,
                      'client_outcome': held.client_outcome, 'send_event': held_event,
                      'settle_ms': cleanup_settle, 'failures': cleanup_failures},
                     ensure_ascii=False), flush=True)
    fresh = run_group(client, 'complete', digests, '全新一轮')
    print(json.dumps(fresh, ensure_ascii=False), flush=True)
    expectations = {'rigged_rejected': bool(rigged_failures),
                    'named_exactly_held': named == [held.x_read_id],
                    'normal_not_blamed': normal_id not in named,
                    'normal_digest_ok': normal_ok,
                    'cleanup_ok': not cleanup_failures,
                    'fresh_valid': fresh['valid']}
    ok = all(expectations.values())
    print(json.dumps({'verdict': 'control', 'expectations': expectations, 'ok': ok},
                     ensure_ascii=False), flush=True)
    return ok


def main():
    parser = argparse.ArgumentParser(description='慢连接终结验收与应失败对照')
    parser.add_argument('scenario', choices=['main', 'control', 'all'])
    args = parser.parse_args()
    ok = True
    if args.scenario in ('main', 'all'):
        with local_node() as client:
            ok = acceptance(client) and ok
    if args.scenario in ('control', 'all'):
        with local_node() as client:
            ok = control(client) and ok
    sys.exit(0 if ok else 1)


if __name__ == '__main__':
    main()
