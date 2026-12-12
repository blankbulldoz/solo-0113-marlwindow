"""现场 B 的进程级佐证：慢读暂停期间采样服务线程的调度状态。

在一个后台线程持有“收头后暂停 85 ms”的连接期间，主线程读取
/proc/<pid>/task/<tid>/stat 的 state 与 delay 字段，证明服务端处理线程
正阻塞在 socket 写（可中断睡眠 S），而不是在做介质 read/inflate。
"""
import argparse
import json
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import monotonic, sleep

from examples.client import Client

PAUSE_MS = 85


def slow_read(host, port, page, barrier):
    with socket.create_connection((host, port), timeout=6) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 * 1024)
        sock.sendall(b'GET /api/pages/ribbon/%d HTTP/1.1\r\nHost: desk\r\n'
                     b'Connection: close\r\n\r\n' % page)
        buffer = b''
        while b'\r\n\r\n' not in buffer:
            part = sock.recv(4096)
            if not part:
                break
            buffer += part
        barrier.wait()
        sleep(PAUSE_MS / 1000)
        while sock.recv(65536):
            pass
    return len(buffer)


def thread_states(pid):
    rows = []
    for tid in os.listdir(f'/proc/{pid}/task'):
        raw = open(f'/proc/{pid}/task/{tid}/stat').read()
        rest = raw.rsplit(')', 1)[1].split()
        state = rest[0]
        utime, stime = int(rest[11]), int(rest[12])
        delay = int(rest[39])  # delayacct_blkio_ticks
        rows.append({'tid': int(tid), 'state': state, 'utime': utime,
                     'stime': stime, 'blkio_delay_ticks': delay})
    return sorted(rows, key=lambda x: x['tid'])


def tcp_states(port):
    hex_port = f'{port:04X}'
    names = {'01': 'ESTABLISHED', '02': 'SYN_SENT', '06': 'TIME_WAIT',
             '08': 'CLOSE_WAIT', '0A': 'LISTEN'}
    found = []
    with open('/proc/net/tcp') as stream:
        for line in stream.read().splitlines()[1:]:
            cols = line.split()
            if cols[1].endswith(':' + hex_port):
                found.append(names.get(cols[3], cols[3]))
    return found


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--url', default='http://127.0.0.1:8063')
    parser.add_argument('--out', default='investigation/runs')
    args = parser.parse_args()
    os.makedirs(args.out, exist_ok=True)
    client = Client(args.url)
    from urllib.parse import urlsplit
    parts = urlsplit(args.url)
    host, port = parts.hostname, parts.port
    pid = client.data('/api/state')['process']['pid']
    declared = {p['number']: p['sha256']
                for p in client.data('/api/shelves/ribbon')['pages']}

    barrier = Barrier(2)
    pool = ThreadPoolExecutor(max_workers=1)
    future = pool.submit(slow_read, host, port, 6, barrier)
    barrier.wait()
    samples = []
    for _ in range(12):
        samples.append({'at_ms': round(monotonic() * 1000, 2),
                        'threads': thread_states(pid),
                        'tcp_on_port': tcp_states(port)})
        sleep(0.007)
    head_bytes = future.result()
    pool.shutdown()
    assert head_bytes > 0
    state_after = client.data('/api/state')
    record = {'pid': pid, 'pause_ms': PAUSE_MS,
              'states_during_pause': samples,
              'note': '整页 SHA-256 核对由 probe.py 完成；本脚本只采线程状态',
              'process_after': state_after['process'],
              'totals': state_after['totals'],
              'declared_page6': declared[6]}
    path = f'{args.out}/threads-{int(monotonic())}.json'
    with open(path, 'w') as stream:
        json.dump(record, stream, ensure_ascii=False, indent=2)
    print(path)
    state_names = {'R': 'running', 'S': 'interruptible_sleep', 'D': 'uninterruptible_io_sleep'}
    for sample in samples:
        counts = {}
        for t in sample['threads']:
            label = state_names.get(t['state'], t['state'])
            counts[label] = counts.get(label, 0) + 1
        print(sample['at_ms'], counts,
              'blkio_delay_ticks=', [t['blkio_delay_ticks'] for t in sample['threads']],
              'tcp=', sample['tcp_on_port'])


if __name__ == '__main__':
    main()
