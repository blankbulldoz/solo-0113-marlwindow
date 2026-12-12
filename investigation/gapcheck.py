"""区分冷读间隔等待与真实介质读：同页型、不同 read_gap_ms 下的冷读对照。

驻留额度保持 0，因此每次都是冷读。对照服务端事件簿里的 read_ms/expand_ms
与 /proc/self/io 增量，说明累计 I/O 计数为何不能单独用于归因。
"""
import argparse
import json
from time import monotonic

from examples.client import Client


def latest_prepare(client, read_id):
    for row in reversed(client.data('/api/events?limit=256')['events']):
        if row.get('stage') == 'prepare' and row.get('request') == read_id:
            return row
    raise RuntimeError('prepare 事件未落簿')


def cold_read(client, page, declared):
    before = client.data('/api/state')['process']
    item = client.page('ribbon', page)
    after = client.data('/api/state')['process']
    event = latest_prepare(client, int(item['request']))
    return {
        'page': page, 'status': item['status'],
        'digest_ok': item['digest'] == declared[page],
        'client_total_ms': item['ms'],
        'server_queue_ms': event['queue_ms'],
        'server_read_ms_includes_gap_sleep': event['read_ms'],
        'server_expand_ms': event['expand_ms'],
        'proc_delta': {
            'read_calls': after['read_calls'] - before['read_calls'],
            'physical_read_bytes': (after['physical_read_bytes']
                                    - before['physical_read_bytes']),
            'cpu_ticks': after['cpu_ticks'] - before['cpu_ticks'],
            'rss_kib': after['rss_kib'], 'threads': after['threads'],
            'fds': after['fds'],
        },
    }


def publish(client, profile):
    gate = client.data('/api/state')['gate']
    return client.data('/api/profile/publish',
                       {'expected': gate['edition'], 'profile': profile})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--url', default='http://127.0.0.1:8063')
    parser.add_argument('--out', default='investigation/runs')
    args = parser.parse_args()
    import os
    os.makedirs(args.out, exist_ok=True)
    client = Client(args.url)
    declared = {p['number']: p['sha256']
                for p in client.data('/api/shelves/ribbon')['pages']}
    base = client.data('/api/state')['gate']['profile']
    base = {**base, 'workers': 2, 'queue': 32, 'wait_ms': 1000, 'resident_bytes': 0}

    record = {'started_at_ms': round(monotonic() * 1000, 2), 'runs': []}
    for gap, page in ((42, 2), (0, 3), (42, 4), (0, 5)):
        edition = publish(client, {**base, 'read_gap_ms': gap})
        record['runs'].append({'read_gap_ms': gap, 'edition': edition['edition'],
                               **cold_read(client, page, declared)})
    # 复原到进入本脚本前的代次
    gate = client.data('/api/state')['gate']
    first_edition = record['runs'][0]['edition']
    record['restore'] = client.data('/api/profile/restore',
                                    {'expected': gate['edition'], 'target': first_edition})
    path = f"{args.out}/gapcheck-{int(monotonic())}.json"
    with open(path, 'w') as stream:
        json.dump(record, stream, ensure_ascii=False, indent=2)
    print(path)
    for run in record['runs']:
        print(f"gap={run['read_gap_ms']:>2}ms read_ms={run['server_read_ms_includes_gap_sleep']} "
              f"expand_ms={run['server_expand_ms']} "
              f"read_calls_delta={run['proc_delta']['read_calls']} "
              f"phys_bytes_delta={run['proc_delta']['physical_read_bytes']} "
              f"digest_ok={run['digest_ok']}")


if __name__ == '__main__':
    main()
