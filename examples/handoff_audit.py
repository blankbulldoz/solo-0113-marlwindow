"""r010（run-8c5_b65t）岗位交接核对：三轮复演与一键重跑。

场景（与任务书逐条对应）：

* ``pending`` 轮：两位值班员对同一在线读取档位各持一份批准；``duty.lin`` 的发布
  响应在客户端侧丢失（原始 socket 发完不读响应），但服务端实际生效。之后用完全
  相同的配置和 26 档确定性滚动，让 24 代历史窗口与 256 条事件窗口都滚过原始
  记录；批准保持待核，核对仍须按批准文件+身份证实原发布。
* ``closed`` 轮：相同配置、相同滚动；接班人 ``succ.he`` 核对后出具结案单，
  事后可从结案单交叉核对发布哈希与代次。
* ``identity`` 轮：另做一次身份对照——``duty.wei`` 的同值批准是陈旧提交被
  409 拒入，只有 ``duty.shen`` 的同值批准实际生效；按 wei 的身份查询必须结论
  “未生效”，并指出真正生效的同值批准归属 shen。

每轮都有 4 路真实 HTTP 读取（mosaic/0、mosaic/2、kiln/0、ribbon/0）全程
陪跑，所有收齐的正文都按清单 SHA-256 与声明长度核对；滚动结束后再发 4 路
新读。全程不重启节点；核对路径只读，绝不调用 restore 复原旧档。

用法：
    python3 -m examples.handoff_audit all
    python3 -m examples.handoff_audit seed --url http://127.0.0.1:8063 \
        --evidence evidence/r010-run-8c5_b65t/live
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from examples.client import Client  # noqa: E402
from marlwindow.audit import check_chain, closure_cross_check  # noqa: E402
from marlwindow.demo import create  # noqa: E402

RUN_ID = 'r010-run-8c5_b65t'
EVIDENCE_DEFAULT = REPO / 'evidence' / RUN_ID
READER_ROUTES = [('mosaic', 0), ('mosaic', 2), ('kiln', 0), ('ribbon', 0)]
N_ROLLING_CHANGES = 26
MIB = 1024 * 1024

# 两位值班员批准的同一个在线读取档位（五项完整设置）。
APPROVED_TIER = {'workers': 6, 'queue': 64, 'wait_ms': 1500,
                 'read_gap_ms': 12, 'resident_bytes': 2 * MIB}

# 与批准档位不同的确定性滚动序列：26 次变更，字段全部在 Settings 限值内。
# 下标 12 刻意给出 220ms 冷读间隔且把驻留额度降为 0，用于制造一次跨变更的
# “已入场旧读”，验证在途读取沿用入场代次并收全摘要。
GAP_SEQUENCE = [0, 5, 10, 15, 20, 0, 5, 10, 15, 20, 0, 10, 220, 10, 20,
                 0, 5, 15, 25, 0, 10, 20, 30, 0, 15, 25]
WORKER_CYCLE = [6, 8, 10, 12, 16]
QUEUE_CYCLE = [32, 48, 64, 80, 96]
WAIT_CYCLE = [1000, 1750, 2500, 1500, 2000]
RESIDENT_CYCLE = [4 * MIB, 1 * MIB, 2 * MIB, 256 * 1024, 8 * MIB]


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def write_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')


def append_jsonl(path: Path, rows):
    with path.open('a', encoding='utf-8') as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')


def rolling_tiers(n=N_ROLLING_CHANGES):
    tiers = []
    for i in range(n):
        tier = {'workers': WORKER_CYCLE[i % 5], 'queue': QUEUE_CYCLE[i % 5],
                'wait_ms': WAIT_CYCLE[i % 5], 'read_gap_ms': GAP_SEQUENCE[i],
                'resident_bytes': RESIDENT_CYCLE[i % 5]}
        if i == 12:
            tier['resident_bytes'] = 0  # 强制下一次 kiln/0 为冷读
        tiers.append(tier)
    return tiers


def start_node(archive: Path, state_dir: Path):
    state_dir.mkdir(parents=True, exist_ok=True)
    log = (state_dir.parent / 'server.log').open('wb')
    proc = subprocess.Popen(
        [sys.executable, '-m', 'marlwindow', '--archive', str(archive),
         '--state-dir', str(state_dir), '--port', '0'],
        cwd=str(REPO), stdout=subprocess.PIPE, stderr=log, text=True)
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError(f'节点未输出启动行，见 {state_dir.parent / "server.log"}')
    address = json.loads(line)
    client = Client(f"http://127.0.0.1:{address['port']}")
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            client.data('/api/state')
            break
        except Exception:
            if proc.poll() is not None:
                raise RuntimeError('节点进程提前退出')
            time.sleep(0.1)
    else:
        raise RuntimeError('节点就绪超时')
    return proc, client, address['instance']


def stop_node(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def expected_pages(client: Client):
    expected = {}
    for shelf in client.data('/api/shelves'):
        name = shelf['name']
        for page in client.data(f'/api/shelves/{name}')['pages']:
            expected[f'{name}/{page["number"]}'] = {'sha256': page['sha256'],
                                                    'size': page['size']}
    return expected


def raw_lossy_publish(client: Client, path: str, body: dict, hold_seconds=0.6):
    """模拟“发布响应没有到达操作员”：发出完整请求后不读响应即丢弃连接。

    服务端在写出响应之前已经完成代次发布与台账追加，因此事后可查证。
    """
    payload = json.dumps(body, ensure_ascii=False).encode('utf-8')
    sock = socket.create_connection((client.host, client.port), timeout=5)
    try:
        sock.sendall(
            f'POST {path} HTTP/1.1\r\nHost: localhost\r\n'
            f'Content-Type: application/json; charset=utf-8\r\n'
            f'Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n'.encode('utf-8')
            + payload)
        time.sleep(hold_seconds)
    finally:
        sock.close()
    return {'simulated': 'client_did_not_receive_response', 'sent_at': now_iso(),
            'body_bytes': len(payload), 'hold_seconds': hold_seconds}


def wait_publish(client: Client, approval_id: str, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        dossier = client.data(f'/api/approvals/{approval_id}')
        if dossier['publish']:
            return dossier
        time.sleep(0.1)
    raise RuntimeError(f'等待 {approval_id} 发布记录超时')


class ReaderFleet:
    """4 路固定路由的持续真实读取；每条实收正文都核对长度与 SHA-256。"""

    def __init__(self, client: Client, expected: dict, jsonl_path: Path):
        self.client = client
        self.expected = expected
        self.jsonl_path = jsonl_path
        self.stop_event = threading.Event()
        self.threads = []
        self.lock = threading.Lock()
        self.receipts = []
        self.failures = []
        self.stats = []

    def _worker(self, index, route):
        shelf, number = route
        key = f'{shelf}/{number}'
        verified = reads = 0
        bytes_total = 0
        editions = set()
        first = last = None
        while not self.stop_event.is_set():
            try:
                item = self.client.page(shelf, number)
            except Exception as exc:  # 读取失败要留痕，但陪跑继续
                with self.lock:
                    self.failures.append({'reader': index, 'route': [shelf, number],
                                          'error': repr(exc), 'at': now_iso()})
                time.sleep(0.05)
                continue
            want = self.expected[key]
            size_ok = item['status'] == 200 and item['size'] == want['size']
            digest_ok = item['status'] == 200 and item['digest'] == want['sha256']
            edition = int(item['edition']) if item.get('edition') else None
            receipt = {'reader': index, 'route': key, 'shelf': shelf, 'page': number,
                       'status': item['status'], 'size': item['size'],
                       'declared_size': want['size'], 'size_ok': size_ok,
                       'digest_ok': digest_ok, 'edition': edition,
                       'residency': item.get('residency'), 'request': item.get('request'),
                       'ms': item['ms'], 'phase': 'companion', 'at': now_iso()}
            with self.lock:
                self.receipts.append(receipt)
            reads += 1
            if size_ok and digest_ok:
                verified += 1
            bytes_total += item['size'] if item['status'] == 200 else 0
            if edition is not None:
                editions.add(edition)
            if first is None:
                first = receipt
            last = receipt
            time.sleep(0.01)
        self.stats.append({'reader': index, 'route': key, 'reads': reads,
                           'verified_full': verified, 'bytes_received': bytes_total,
                           'editions_seen': sorted(editions),
                           'first_request': (first or {}).get('request'),
                           'last_request': (last or {}).get('request'),
                           'last_ms': (last or {}).get('ms')})

    def start(self):
        for index, route in enumerate(READER_ROUTES):
            thread = threading.Thread(target=self._worker, args=(index, route),
                                      name=f'companion-{index}', daemon=True)
            thread.start()
            self.threads.append(thread)

    def wait_all_first_receipt(self, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.lock:
                counts = {r['reader'] for r in self.receipts}
            if len(counts) == len(READER_ROUTES):
                return
            time.sleep(0.05)
        raise RuntimeError('4 路陪跑读取未能全部发出首读')

    def stop(self):
        self.stop_event.set()
        for thread in self.threads:
            thread.join(timeout=15)

    def counts(self):
        with self.lock:
            receipts = list(self.receipts)
        return {'receipts': len(receipts),
                'verified': sum(1 for r in receipts if r['size_ok'] and r['digest_ok']),
                'bad': sum(1 for r in receipts if not (r['size_ok'] and r['digest_ok'])),
                'errors': len(self.failures)}

    def fresh_reads(self):
        """滚动结束后的 4 路新读，独立收全响应并验摘要。"""
        results = []

        def one(index, route):
            shelf, number = route
            item = self.client.page(shelf, number)
            want = self.expected[f'{shelf}/{number}']
            return {'reader': index, 'route': f'{shelf}/{number}',
                    'status': item['status'], 'size': item['size'],
                    'declared_size': want['size'],
                    'size_ok': item['status'] == 200 and item['size'] == want['size'],
                    'digest_ok': item['status'] == 200 and item['digest'] == want['sha256'],
                    'edition': int(item['edition']) if item.get('edition') else None,
                    'residency': item.get('residency'), 'request': item.get('request'),
                    'ms': item['ms'], 'phase': 'fresh', 'at': now_iso()}

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda pair: one(pair[0], pair[1]),
                                    list(enumerate(READER_ROUTES))))
        return results

    def flush_jsonl(self):
        with self.lock:
            rows = list(self.receipts)
        append_jsonl(self.jsonl_path, rows)
        return len(rows)

    def summary(self, fresh):
        counts = self.counts()
        return {'companion': {**counts, 'per_reader': sorted(self.stats, key=lambda x: x['reader']),
                              'failures': self.failures[-20:]},
                'fresh': fresh,
                'fresh_all_verified': all(r['status'] == 200 and r['size_ok'] and r['digest_ok']
                                          for r in fresh),
                'companion_all_verified': counts['bad'] == 0 and counts['errors'] == 0
                                          and counts['verified'] == counts['receipts']}


def run_rolling(client: Client, rd: Path, roll_approval_id: str, primary_edition: int):
    """执行 26 档确定性滚动 + 4 路陪跑，等待代次/事件窗口双双滚过原记录。"""
    tiers = rolling_tiers()
    fleet = ReaderFleet(client, expected_pages(client), rd / 'reads-companion.jsonl')
    fleet.start()
    fleet.wait_all_first_receipt()
    time.sleep(0.15)  # 让陪跑流量先进入稳定循环

    changes = []
    inflight = None
    current = client.data('/api/state')['gate']['edition']
    i = 0
    while i < len(tiers):
        tier = tiers[i]
        if i == 12:
            # 先以高冷读间隔 + 零驻留发布第 12 档，再放一个 kiln/0 冷读入场。
            state12 = client.data('/api/profile/publish',
                                  {'expected': current, 'profile': tier})
            edition12 = state12['edition']
            current = edition12
            pool = ThreadPoolExecutor(max_workers=1)
            future = pool.submit(client.page, 'kiln', 0)
            deadline = time.time() + 2
            while time.time() < deadline:
                if client.data('/api/state')['gate']['active'] >= 1:
                    break
                time.sleep(0.01)
            time.sleep(0.08)  # 确保该读已进入 220ms 冷读等待
            tier13 = tiers[13]
            state13 = client.data('/api/profile/publish',
                                  {'expected': edition12, 'profile': tier13})
            edition13 = state13['edition']
            current = edition13
            item = future.result(timeout=20)
            pool.shutdown(wait=False)
            want = fleet.expected['kiln/0']
            inflight = {
                'route': 'kiln/0', 'admitted_edition': int(item['edition']),
                'tier12_edition': edition12, 'tier13_edition': edition13,
                'protected_edition_matches': int(item['edition']) == edition12,
                'status': item['status'], 'size': item['size'],
                'size_ok': item['size'] == want['size'],
                'digest_ok': item['digest'] == want['sha256'], 'ms': item['ms'],
                'residency': item['residency'], 'request': item['request'],
                'note': '读取在第12档入场，第13档发布期间在途完成，沿用入场代次'}
            changes.append({'index': 12, 'edition_after': edition12, 'tier': tier})
            changes.append({'index': 13, 'edition_after': edition13, 'tier': tier13,
                            'inflight_protected_read': inflight['request']})
            i = 14
            continue
        result = client.data('/api/profile/publish', {'expected': current, 'profile': tier})
        current = result['edition']
        changes.append({'index': i, 'edition_after': current, 'tier': tier})
        i += 1

    final_edition = current
    # 等待两个有界窗口都滚过原始记录：24 代历史不含原代次；256 事件不含原批准激活。
    deadline = time.time() + 120
    roll = {'waited_ms': None, 'history_editions': [], 'original_edition_in_history': True,
            'original_activation_rolled': False, 'companion_verified': 0}
    started = time.monotonic()
    while time.time() < deadline:
        state = client.data('/api/state')
        history_editions = [item['edition'] for item in state['gate']['history']]
        events = client.data('/api/events?limit=256')['events']
        original_events = [e for e in events
                          if e.get('approval_id') == roll_approval_id
                          and e.get('stage') == 'activation']
        counts = fleet.counts()
        roll['history_editions'] = history_editions
        roll['original_edition_in_history'] = primary_edition in history_editions
        roll['original_activation_rolled'] = not original_events
        roll['companion_verified'] = counts['verified']
        if (not roll['original_edition_in_history']
                and roll['original_activation_rolled']
                and counts['verified'] >= 120 and counts['bad'] == 0):
            roll['waited_ms'] = round((time.monotonic() - started) * 1000, 1)
            break
        time.sleep(0.2)

    fleet.stop()
    receipt_count = fleet.flush_jsonl()
    fresh = fleet.fresh_reads()
    read_summary = fleet.summary(fresh)

    # 旧代次复原探针：原代次应已不在 24 代窗口，restore 必须 404（核对脚本本身不调用复原）。
    restore_probe = client.data('/api/profile/restore',
                                {'expected': final_edition, 'target': primary_edition},
                                status=404)

    evidence = {
        'n_rolling_changes': N_ROLLING_CHANGES,
        'approved_primary_edition': primary_edition,
        'final_edition': final_edition,
        'changes': changes,
        'roll': roll,
        'inflight_protected_read': inflight,
        'old_edition_restore_probe': restore_probe,
        'reads': read_summary,
        'companion_receipts_written': receipt_count,
    }
    write_json(rd / 'changes.json', changes)
    write_json(rd / 'reads-fresh.json', fresh)
    write_json(rd / 'rolling-evidence.json', evidence)
    return evidence


def run_cli_verify(rd: Path, approval_id: str, operator: str, role: str,
                   expect: str | None, out_name: str):
    out_json = rd / f'cli-{out_name}.json'
    cmd = [sys.executable, '-m', 'marlwindow.audit', 'verify',
           '--url', f'http://127.0.0.1:{_PORT_HOLDER["port"]}',
           '--approval', approval_id, '--operator', operator, '--role', role,
           '--out', str(out_json)]
    if expect:
        cmd += ['--expect', expect]
    env = dict(os.environ, PYTHONPATH=str(REPO) + os.pathsep + os.environ.get('PYTHONPATH', ''))
    proc = subprocess.run(cmd, cwd=str(REPO), env=env, capture_output=True, text=True, timeout=60)
    (rd / f'cli-{out_name}.stdout.txt').write_text(proc.stdout + proc.stderr, encoding='utf-8')
    if proc.returncode != 0:
        raise RuntimeError(f'CLI 核对失败 {approval_id}/{operator} rc={proc.returncode}\n'
                           f'{proc.stdout}\n{proc.stderr}')
    return proc.stdout


_PORT_HOLDER = {'port': None}


def save_chain(client: Client, rd: Path):
    chain = client.data('/api/audit/chain')
    write_json(rd / 'chain.json', chain)
    ok, errors = check_chain(chain['records'])
    if not ok:
        raise AssertionError(f'哈希链校验失败：{errors}')
    return chain


def fetch_and_save_dossiers(client: Client, rd: Path, approval_ids):
    dossiers = {}
    for approval_id in approval_ids:
        dossier = client.data(f'/api/approvals/{approval_id}')
        write_json(rd / f'dossier-{approval_id}.json', dossier)
        dossiers[approval_id] = dossier
    return dossiers


def verify_report(client: Client, approval_id: str, operator: str, role: str, rd: Path,
                   tag: str):
    from urllib.parse import urlencode
    query = urlencode({'approval': approval_id, 'operator': operator, 'role': role})
    report = client.data(f'/api/audit/verify?{query}')
    write_json(rd / f'verify-{tag}.json', report)
    return report


def assert_base_rolling(ev, label):
    roll = ev['roll']
    assert ev['n_rolling_changes'] == N_ROLLING_CHANGES
    assert ev['final_edition'] == ev['approved_primary_edition'] + N_ROLLING_CHANGES, \
        f'{label}: 代次滚动数量不符 {ev["final_edition"]}'
    assert not roll['original_edition_in_history'], f'{label}: 原代次仍在历史窗口'
    assert roll['original_activation_rolled'], f'{label}: 原激活事件仍在 256 事件窗口'
    assert roll['waited_ms'] is not None, f'{label}: 滚动等待条件未在时限内满足'
    assert ev['old_edition_restore_probe'].get('error') == 'unknown_edition', \
        f'{label}: 旧代次复原探针未返回 unknown_edition'
    inflight = ev['inflight_protected_read']
    assert inflight and inflight['protected_edition_matches'] and inflight['digest_ok'] \
        and inflight['size_ok'], f'{label}: 在途旧读保护/摘要失败'
    reads = ev['reads']
    assert reads['companion_all_verified'], f'{label}: 陪跑读取存在未验全响应 ' \
        f"{reads['companion']}"
    assert reads['fresh_all_verified'], f'{label}: 新读摘要核对失败 {reads["fresh"]}'
    assert reads['companion']['verified'] >= 120


def scenario_pending(client: Client, rd: Path, prefix: str, port: int):
    _PORT_HOLDER['port'] = port
    lin_id, zhao_id = f'{prefix}-LIN', f'{prefix}-ZHAO'
    write_json(rd / 'scenario.json', {'kind': 'pending', 'prefix': prefix,
                                     'approved_tier': APPROVED_TIER})
    client.data('/api/approvals', {'approval_id': lin_id, 'operator': 'duty.lin',
                                   'role': 'duty', 'tier': APPROVED_TIER,
                                   'note': 'r010 待核轮：与 duty.zhao 同值批准'}, status=201)
    client.data('/api/approvals', {'approval_id': zhao_id, 'operator': 'duty.zhao',
                                   'role': 'duty', 'tier': APPROVED_TIER,
                                   'note': 'r010 待核轮：同值第二份批准'}, status=201)
    loss = raw_lossy_publish(client, '/api/profile/publish',
                             {'expected': 1, 'profile': APPROVED_TIER,
                              'approval_id': lin_id, 'operator': 'duty.lin',
                              'role': 'duty'})
    lin_dossier = wait_publish(client, lin_id)
    primary_edition = lin_dossier['publish']['edition']
    assert primary_edition == 2, f'期望首个批准发布在代次2，实际 {primary_edition}'
    zhao_conflict = client.data('/api/profile/publish',
                                {'expected': 1, 'profile': APPROVED_TIER,
                                 'approval_id': zhao_id, 'operator': 'duty.zhao'},
                                status=409)
    incident = {'lost_response': loss, 'lin_publish': lin_dossier['publish'],
                'zhao_stale_submit': {'expected': 1, 'result': zhao_conflict},
                'primary_edition': primary_edition}
    write_json(rd / 'incident.json', incident)
    print(f'  [pending] lin 丢响应发布已入账：代次 {primary_edition} '
          f"{lin_dossier['publish']['effective_at']}；zhao 陈旧提交 -> "
          f"{zhao_conflict['error']}", flush=True)

    ev = run_rolling(client, rd, roll_approval_id=lin_id,
                     primary_edition=primary_edition)
    assert_base_rolling(ev, 'pending')

    dossiers = fetch_and_save_dossiers(client, rd, [lin_id, zhao_id])
    lin_report = verify_report(client, lin_id, 'duty.lin', 'duty', rd, 'duty-lin')
    zhao_report = verify_report(client, zhao_id, 'duty.zhao', 'duty', rd, 'duty-zhao')
    chain = save_chain(client, rd)
    cli_out = run_cli_verify(rd, lin_id, 'duty.lin', 'duty', 'effective', 'duty-lin')
    assert '当时是否生效 : 是' in cli_out

    state = client.data('/api/state')
    assert lin_report['effective'] is True
    assert lin_report['publish']['edition'] == primary_edition
    assert lin_report['publish']['operator'] == 'duty.lin'
    assert lin_report['publish']['instance'] == state['process']['instance']
    assert lin_report['closure'] is None
    assert lin_report['current']['published_edition_in_history'] is False
    assert lin_report['current']['approved_tier_active'] is False
    cap_pub = next(a for a in lin_report['capabilities']
                   if a['action'] == 'publish_against_approval')
    assert cap_pub['allowed'] is False
    assert zhao_report['effective'] is False
    assert any(a['error_code'] == 'edition_conflict'
               for a in zhao_report['denied_attempts'])
    same = {item['approval_id']: item for item in zhao_report['same_value_approvals']}
    assert lin_id in same and same[lin_id]['effective'] is True
    assert same[lin_id]['edition'] == primary_edition
    assert same[lin_id]['operator'] == 'duty.lin'
    assert check_chain(chain['records'])[0]
    result = {'kind': 'pending', 'approval_queried': lin_id, 'operator': 'duty.lin',
              'effective': True, 'edition': primary_edition,
              'effective_at': lin_report['publish']['effective_at'],
              'record_hash': lin_report['publish']['record_hash'],
              'zhao_approval': zhao_id, 'zhao_effective': False,
              'closed': False, 'roll': ev['roll'], 'reads_summary': ev['reads'],
              'final_edition': ev['final_edition'], 'chain_records': len(chain['records'])}
    write_json(rd / 'round-result.json', result)
    return result


def scenario_closed(client: Client, rd: Path, prefix: str, port: int, closure_id: str):
    _PORT_HOLDER['port'] = port
    lin_id, zhao_id = f'{prefix}-LIN', f'{prefix}-ZHAO'
    write_json(rd / 'scenario.json', {'kind': 'closed', 'prefix': prefix,
                                     'closure_id': closure_id,
                                     'approved_tier': APPROVED_TIER})
    client.data('/api/approvals', {'approval_id': lin_id, 'operator': 'duty.lin',
                                   'role': 'duty', 'tier': APPROVED_TIER,
                                   'note': 'r010 办结轮：丢失响应的原批准'}, status=201)
    client.data('/api/approvals', {'approval_id': zhao_id, 'operator': 'duty.zhao',
                                   'role': 'duty', 'tier': APPROVED_TIER,
                                   'note': 'r010 办结轮：同值第二份批准'}, status=201)
    loss = raw_lossy_publish(client, '/api/profile/publish',
                             {'expected': 1, 'profile': APPROVED_TIER,
                              'approval_id': lin_id, 'operator': 'duty.lin',
                              'role': 'duty'})
    lin_dossier = wait_publish(client, lin_id)
    primary_edition = lin_dossier['publish']['edition']
    assert primary_edition == 2
    zhao_conflict = client.data('/api/profile/publish',
                                {'expected': 1, 'profile': APPROVED_TIER,
                                 'approval_id': zhao_id, 'operator': 'duty.zhao'},
                                status=409)
    write_json(rd / 'incident.json', {'lost_response': loss,
                                      'lin_publish': lin_dossier['publish'],
                                      'zhao_stale_submit': {'expected': 1,
                                                            'result': zhao_conflict},
                                      'primary_edition': primary_edition})
    print(f'  [closed] lin 发布入账代次 {primary_edition}；开始相同滚动', flush=True)

    ev = run_rolling(client, rd, roll_approval_id=lin_id,
                     primary_edition=primary_edition)
    assert_base_rolling(ev, 'closed')

    # 接班人先做只读核对（查询身份入台账），再出具结案单。
    pre_close = verify_report(client, lin_id, 'succ.he', 'successor', rd, 'succ-before-close')
    assert pre_close['effective'] and pre_close['closure'] is None
    close_response = client.data(f'/api/approvals/{lin_id}/close', {
        'operator': 'succ.he', 'role': 'successor', 'closure_id': closure_id,
        'finding': '历史代次与事件窗口均已滚动；按批准号+duty.lin 身份在哈希台账中'
                   f"证实代次 {primary_edition} 发布与档位摘要，准予办结。"})
    write_json(rd / 'closure.json', close_response['closure'])
    idempotent = client.data(f'/api/approvals/{lin_id}/close', {
        'operator': 'succ.he', 'role': 'successor', 'closure_id': closure_id})
    assert idempotent['idempotent'] is True
    assert idempotent['closure']['closure_id'] == closure_id

    dossiers = fetch_and_save_dossiers(client, rd, [lin_id, zhao_id])
    chain = save_chain(client, rd)
    closure = close_response['closure']
    cross_ok, cross_errors = closure_cross_check(closure, chain['records'])
    assert cross_ok, f'结案单交叉核对失败：{cross_errors}'
    # 落盘证据目录的离线 bundle 核对（另一台值班机可拷贝该目录执行）。
    bundle_proc = subprocess.run(
        [sys.executable, '-m', 'marlwindow.audit', 'bundle', '--round-dir', str(rd)],
        cwd=str(REPO), env=dict(os.environ, PYTHONPATH=str(REPO)),
        capture_output=True, text=True, timeout=60)
    (rd / 'cli-bundle.stdout.txt').write_text(
        bundle_proc.stdout + bundle_proc.stderr, encoding='utf-8')
    assert bundle_proc.returncode == 0, \
        f'bundle 离线核对失败 rc={bundle_proc.returncode}\n{bundle_proc.stdout}\n{bundle_proc.stderr}'
    cli_out = run_cli_verify(rd, lin_id, 'succ.he', 'successor', 'effective', 'succ-close')
    assert '结案单' in cli_out and closure_id in cli_out

    post_report = verify_report(client, lin_id, 'succ.he', 'successor', rd, 'succ-after-close')
    assert post_report['closure'] and post_report['closure']['closure_id'] == closure_id
    cap_close = next(a for a in post_report['capabilities']
                     if a['action'] == 'close_approval')
    assert cap_close['allowed'] is False
    state = client.data('/api/state')
    assert closure['instance'] == state['process']['instance']
    result = {'kind': 'closed', 'approval_queried': lin_id, 'operator': 'duty.lin',
              'successor': 'succ.he', 'effective': True, 'edition': primary_edition,
              'effective_at': lin_dossier['publish']['effective_at'],
              'publish_hash': lin_dossier['publish']['record_hash'],
              'closure_id': closure_id, 'closed_at': closure['closed_at'],
              'closure_hash': closure['record_hash'],
              'closure_cross_check': True, 'bundle_check_rc': 0,
              'zhao_approval': zhao_id, 'zhao_effective': False, 'closed': True,
              'roll': ev['roll'], 'reads_summary': ev['reads'],
              'final_edition': ev['final_edition'],
              'chain_records': len(chain['records'])}
    write_json(rd / 'round-result.json', result)
    print(f'  [closed] 结案单 {closure_id} 已出具并通过哈希交叉核对', flush=True)
    return result


def scenario_identity(client: Client, rd: Path, prefix: str, port: int):
    _PORT_HOLDER['port'] = port
    wei_id, shen_id = f'{prefix}-WEI', f'{prefix}-SHEN'
    write_json(rd / 'scenario.json', {'kind': 'identity', 'prefix': prefix,
                                     'queried_approval': wei_id,
                                     'other_approval': shen_id,
                                     'approved_tier': APPROVED_TIER})
    client.data('/api/approvals', {'approval_id': wei_id, 'operator': 'duty.wei',
                                   'role': 'duty', 'tier': APPROVED_TIER,
                                   'note': '身份对照：同值但本人提交陈旧'}, status=201)
    client.data('/api/approvals', {'approval_id': shen_id, 'operator': 'duty.shen',
                                   'role': 'duty', 'tier': APPROVED_TIER,
                                   'note': '身份对照：只有这份同值批准实际生效'}, status=201)
    shen_result = client.data('/api/profile/publish',
                              {'expected': 1, 'profile': APPROVED_TIER,
                               'approval_id': shen_id, 'operator': 'duty.shen',
                               'role': 'duty'})
    primary_edition = shen_result['edition']
    assert primary_edition == 2
    wei_conflict = client.data('/api/profile/publish',
                               {'expected': 1, 'profile': APPROVED_TIER,
                                'approval_id': wei_id, 'operator': 'duty.wei',
                                'role': 'duty'}, status=409)
    write_json(rd / 'incident.json', {
        'only_effective': {'approval_id': shen_id, 'operator': 'duty.shen',
                           'edition': primary_edition, 'response_edition': shen_result},
        'queried_stale_submit': {'approval_id': wei_id, 'operator': 'duty.wei',
                                 'expected': 1, 'result': wei_conflict},
        'primary_edition': primary_edition})
    print(f'  [identity] shen 同值批准生效代次 {primary_edition}；wei 陈旧提交 -> '
          f"{wei_conflict['error']}", flush=True)

    ev = run_rolling(client, rd, roll_approval_id=shen_id,
                     primary_edition=primary_edition)
    assert_base_rolling(ev, 'identity')

    dossiers = fetch_and_save_dossiers(client, rd, [wei_id, shen_id])
    wei_report = verify_report(client, wei_id, 'duty.wei', 'duty', rd, 'duty-wei')
    shen_report = verify_report(client, shen_id, 'duty.shen', 'duty', rd, 'duty-shen')
    chain = save_chain(client, rd)
    cli_out = run_cli_verify(rd, wei_id, 'duty.wei', 'duty', 'none', 'duty-wei-not-effective')
    assert '当时是否生效 : 否' in cli_out
    run_cli_verify(rd, shen_id, 'duty.shen', 'duty', 'effective', 'duty-shen-effective')

    assert wei_report['effective'] is False
    assert any(a['error_code'] == 'edition_conflict'
               for a in wei_report['denied_attempts'])
    same = {item['approval_id']: item for item in wei_report['same_value_approvals']}
    assert shen_id in same and same[shen_id]['effective'] is True
    assert same[shen_id]['operator'] == 'duty.shen'
    assert same[shen_id]['edition'] == primary_edition
    assert same[shen_id]['record_hash'] == shen_report['publish']['record_hash']
    assert shen_report['effective'] is True and shen_report['publish']['operator'] == 'duty.shen'
    assert wei_report['current']['approved_tier_active'] is False
    assert check_chain(chain['records'])[0]
    result = {'kind': 'identity', 'approval_queried': wei_id, 'operator': 'duty.wei',
              'effective': False, 'denied': wei_report['denied_attempts'],
              'same_value_effective': same[shen_id],
              'other_approval': shen_id, 'other_operator': 'duty.shen',
              'other_edition': primary_edition, 'closed': False,
              'roll': ev['roll'], 'reads_summary': ev['reads'],
              'final_edition': ev['final_edition'], 'chain_records': len(chain['records'])}
    write_json(rd / 'round-result.json', result)
    print(f'  [identity] wei 查询结论未生效；同值生效归属 duty.shen 代次 '
          f'{primary_edition}', flush=True)
    return result


def build_report(bundle: dict, evidence: Path):
    lines = []
    lines.append('# r010 / run-8c5_b65t 岗位交接核对 · 复演报告')
    lines.append('')
    lines.append(f"- 运行时间（UTC）：{bundle['started_at']} → {bundle['finished_at']}")
    lines.append(f"- Python：{bundle['python']}；工作区：`{REPO}`")
    lines.append('- 相同配置：确定性备份包（mosaic/kiln/ribbon，25 页）+ 默认起始策略 '
                 'workers=4/queue=32/wait_ms=1000/read_gap_ms=0/resident=4MiB')
    lines.append(f"- 相同历史滚动：每轮 {N_ROLLING_CHANGES} 档确定性变更"
                 f"（序列见 `config.json` 与各轮 `changes.json`），4 路真实读取陪跑")
    lines.append('- 台账为只追加 SHA-256 哈希链，不随 24 代 / 256 条窗口滚动；'
                 '核对通道只读，未使用 restore 复原旧档')
    lines.append('')
    lines.append('## 三轮结论')
    lines.append('')
    lines.append('| 轮次 | 批准文件 / 身份 | 当时生效 | 代次 / 时间(UTC) | 办结 | 关键证据 |')
    lines.append('| --- | --- | --- | --- | --- | --- |')
    for r in bundle['rounds']:
        if r['kind'] == 'identity':
            verdict = f"否（同值生效者：{r['other_operator']} 代次 {r['other_edition']}）"
            when = f"对照代次 {r['other_edition']}"
            closed = '否'
            evidence_ref = f"round-identity/verify-duty-wei.json"
        else:
            verdict = '是' if r['effective'] else '否'
            when = f"{r['edition']} / {r['effective_at']}"
            closed = f"是 {r['closure_id']}" if r['closed'] else '否（保持待核）'
            evidence_ref = f"round-{r['kind']}/round-result.json"
        lines.append(f"| {r['kind']} | `{r['approval_queried']}` / `{r['operator']}` "
                     f"| {verdict} | {when} | {closed} | `{evidence_ref}` |")
    lines.append('')
    lines.append('## 给接班机的实际核对操作（对在线节点）')
    lines.append('')
    lines.append('```bash')
    lines.append('python3 -m marlwindow.audit verify \\')
    lines.append('  --url http://127.0.0.1:8063 \\')
    lines.append('  --approval <批准文件号> --operator <具体操作身份> \\')
    lines.append('  --role successor --out verify-report.json')
    lines.append('```')
    lines.append('')
    lines.append('输出包含：当时是否生效、生效代次与 UTC 时间、发布/结案记录哈希、'
                 '同值批准的身份归属、该身份当前可用动作，以及哈希链完整性与实例一致性。')
    lines.append('')
    lines.append('## 一条命令重跑全部核对')
    lines.append('')
    lines.append('```bash')
    lines.append('bash scripts/r010-verify.sh')
    lines.append('# 等价于：python3 -m examples.handoff_audit all')
    lines.append('```')
    lines.append('')
    lines.append('## 另一台值班机离线查证交回记录')
    lines.append('')
    lines.append('```bash')
    lines.append('python3 -m marlwindow.audit bundle --round-dir '
                 'evidence/r010-run-8c5_b65t/round-closed')
    lines.append('```')
    lines.append('')
    lines.append('## 证据目录')
    lines.append('')
    for name in ('round-pending', 'round-closed', 'round-identity'):
        lines.append(f'- `{name}/`：`dossier-*.json`（批准+发布+拒入+结案档案）、'
                     '`chain.json`（哈希链）、`incident.json`（丢响应编排）、'
                     '`changes.json`（26 档滚动）、`rolling-evidence.json`（窗口滚动断言、'
                     '在途旧读、读取汇总）、`reads-companion.jsonl`（4 路逐条实收核对）、'
                     '`reads-fresh.json`（滚动后新读）、`verify-*.json`、'
                     '`cli-*.stdout.txt`、`round-result.json`、`server.log`')
    lines.append('')
    lines.append('## 复演自带的硬性断言')
    lines.append('')
    lines.append('1. 每轮 26 次变更后当前代次 = 原发布代次 + 26，原代次滚出 24 代窗口，'
                 '`restore target=原代次` 返回 `unknown_edition`；')
    lines.append('2. 256 条事件窗口中原始批准激活事件已消失，而台账按批准身份仍能查到发布；')
    lines.append('3. 4 路陪跑与 4 路新读全部 200、长度等于清单页大小、SHA-256 等于清单摘要；')
    lines.append('4. 跨第 12→13 档的在途 kiln/0 读取沿用入场代次且摘要正确；')
    lines.append('5. pending 轮无结案单仍可证实原发布；closed 轮结案单与链上发布记录'
                 '序号/哈希/代次/档位摘要四项一致；identity 轮未生效身份不会被同值别人的'
                 '发布冒充。')
    (evidence / 'REPORT.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')


def cmd_all(args):
    evidence = Path(args.evidence).resolve()
    if evidence.exists():
        shutil.rmtree(evidence)
    evidence.mkdir(parents=True)
    archive = evidence / 'archive'
    create(str(archive))
    write_json(evidence / 'config.json', {
        'run_id': RUN_ID, 'started_at': now_iso(),
        'archive': 'deterministic marlwindow demo package (mosaic/kiln/ribbon)',
        'default_settings': {'workers': 4, 'queue': 32, 'wait_ms': 1000,
                             'read_gap_ms': 0, 'resident_bytes': 4 * MIB},
        'approved_tier': APPROVED_TIER, 'n_rolling_changes': N_ROLLING_CHANGES,
        'rolling_tiers': rolling_tiers(), 'reader_routes': READER_ROUTES,
        'readers': 4, 'no_restart_per_round': True,
        'rerun_command': 'bash scripts/r010-verify.sh'})
    bundle = {'run_id': RUN_ID, 'started_at': now_iso(),
              'python': sys.version.split()[0], 'evidence_dir': str(evidence),
              'rounds': []}
    round_specs = [
        ('pending', 'AP-R010-A', 'CL-R010-A-NONE'),
        ('closed', 'AP-R010-C', 'CL-R010-C-LIN'),
        ('identity', 'AP-R010-X', None),
    ]
    for kind, prefix, closure_id in round_specs:
        rd = evidence / f'round-{kind}'
        rd.mkdir()
        state_dir = rd / 'state'
        proc, client, instance = start_node(archive, state_dir)
        print(f'=== 轮次 {kind}：节点 {client.host}:{client.port} 实例 {instance[:12]} ===',
              flush=True)
        try:
            if kind == 'pending':
                result = scenario_pending(client, rd, prefix, client.port)
            elif kind == 'closed':
                result = scenario_closed(client, rd, prefix, client.port, closure_id)
            else:
                result = scenario_identity(client, rd, prefix, client.port)
            result['instance'] = instance
            bundle['rounds'].append(result)
        finally:
            stop_node(proc)
    bundle['finished_at'] = now_iso()
    bundle['totals'] = {
        'rounds': len(bundle['rounds']),
        'rolling_changes_across_rounds': len(bundle['rounds']) * N_ROLLING_CHANGES,
        'companion_verified_reads': sum(r['reads_summary']['companion']['verified']
                                        for r in bundle['rounds']),
        'fresh_verified_reads': sum(len(r['reads_summary']['fresh'])
                                    for r in bundle['rounds']),
    }
    write_json(evidence / 'bundle.json', bundle)
    build_report(bundle, evidence)
    (evidence / 'RERUN-COMMAND.txt').write_text(
        'cd /workspace && bash scripts/r010-verify.sh\n'
        '# 或：cd /workspace && python3 -m examples.handoff_audit all\n', encoding='utf-8')
    print('\n=== 全部三轮复演通过 ===', flush=True)
    print(json.dumps(bundle['totals'], ensure_ascii=False, indent=2), flush=True)
    print(f'证据包：{evidence}', flush=True)
    print('重跑核对命令：bash scripts/r010-verify.sh', flush=True)
    return 0


def cmd_seed(args):
    """对一个已经在运行的节点执行 closed 轮编排（用于留下可直接核对的在线节点）。"""
    evidence = Path(args.evidence).resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    rd = evidence / 'round-closed'
    rd.mkdir(exist_ok=True)
    client = Client(args.url)
    client.data('/api/state')
    prefix = args.prefix
    closure_id = args.closure_id
    result = scenario_closed(client, rd, prefix, urllib_parse_port(args.url), closure_id)
    write_json(rd / 'round-result.json', result)
    print('\n=== 在线交接种子场景完成 ===')
    print(f'核对命令：python3 -m marlwindow.audit verify --url {args.url} '
          f"--approval {result['approval_queried']} --operator {result['successor']} "
          f'--role successor')
    return 0


def urllib_parse_port(url):
    from urllib.parse import urlsplit
    return urlsplit(url).port or 80


def main(argv=None):
    parser = argparse.ArgumentParser(description='r010 批准身份交接核对复演')
    sub = parser.add_subparsers(dest='command', required=True)
    all_parser = sub.add_parser('all', help='三轮完整复演并产出证据包')
    all_parser.add_argument('--evidence', default=EVIDENCE_DEFAULT)
    seed_parser = sub.add_parser('seed', help='向运行中的节点播种 closed 场景')
    seed_parser.add_argument('--url', default='http://127.0.0.1:8063')
    seed_parser.add_argument('--evidence', default=EVIDENCE_DEFAULT / 'live')
    seed_parser.add_argument('--prefix', default='AP-R010-LIVE')
    seed_parser.add_argument('--closure-id', default='CL-R010-LIVE-LIN')
    args = parser.parse_args(argv)
    if args.command == 'all':
        return cmd_all(args)
    if args.command == 'seed':
        return cmd_seed(args)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
