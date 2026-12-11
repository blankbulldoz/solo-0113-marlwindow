"""Generate repeatable restore traffic and check the actual client receipts."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from math import ceil
from threading import Barrier

from examples.client import Client


def wave(client, pages):
    barrier = Barrier(len(pages))

    def read(item):
        barrier.wait(timeout=3)
        return client.page(*item)

    with ThreadPoolExecutor(max_workers=len(pages)) as pool:
        return list(pool.map(read, pages))


def summary(results):
    elapsed = sorted(item['ms'] for item in results)
    return {'count': len(elapsed), 'statuses': dict(Counter(item['status'] for item in results)),
            'p95_ms': elapsed[ceil(len(elapsed) * .95) - 1], 'max_ms': elapsed[-1],
            'residency': dict(Counter(item['residency'] or 'unserved' for item in results))}


def workload(name, count):
    if name == 'repeat':
        return [('ribbon', 0)] * count
    if name == 'sweep':
        return [('kiln', n % 12) for n in range(count)]
    return [('ribbon', 1), ('mosaic', 0), ('kiln', 2), ('mosaic', 1)] * (count // 4) + [
        ('mosaic', 2)] * (count % 4)


def main():
    parser = argparse.ArgumentParser(description='从真实 HTTP 入口重放本地还原流量')
    parser.add_argument('scenario', choices=['repeat', 'sweep', 'mixed'])
    parser.add_argument('--url', default='http://127.0.0.1:8063')
    parser.add_argument('--clients', type=int, choices=range(1, 33), default=8, metavar='1..32')
    parser.add_argument('--waves', type=int, choices=range(1, 31), default=3, metavar='1..30')
    args = parser.parse_args()
    client = Client(args.url)
    pages = workload(args.scenario, args.clients)
    declared = {name: {p['number']: p['sha256'] for p in client.data(f'/api/shelves/{name}')['pages']}
                for name in {name for name, _ in pages}}
    before = client.data('/api/state')
    results = []
    for _ in range(args.waves):
        values = wave(client, pages)
        for (name, page), item in zip(pages, values):
            if item['status'] == 200 and item['digest'] != declared[name][page]:
                raise RuntimeError(f'客户端核对失败：{name}/{page}')
        results.extend(values)
    after = client.data('/api/state')
    print(json.dumps({**summary(results), 'pid': before['process']['pid'],
                      'same_instance': before['process']['instance'] == after['process']['instance'],
                      'totals_before': before['totals'], 'totals_after': after['totals']}, ensure_ascii=False))


if __name__ == '__main__':
    main()
