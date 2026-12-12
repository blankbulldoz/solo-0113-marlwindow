"""批准文件 / 发布 / 办结的追加式核对台账（r010 岗位交接）。

与 ``Editions`` 只保留最近 24 个代次、``ReadLog`` 只保留最近 256 条事件不同，
本台账只追加、不滚动，并用 SHA-256 哈希链把每条记录串起来。它回答接班机的三个
问题：

* 某份批准文件 + 某个具体操作身份，当时的发布是否真的生效；
* 生效的代次与时间；
* 该身份当前在系统里还能执行哪些动作。

记录既可以只留在进程内存，也可以在给定 ``state_dir`` 时追加落盘为
``audit.jsonl``，供另一台值班机通过 HTTP 或拷贝回来的证据目录独立复核。
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import threading
import time
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from marlwindow.errors import Problem
from marlwindow.settings import Settings

SCHEMA = 'marlwindow/handoff-audit/v1'
GENESIS_HASH = '0' * 64
APPROVAL_ID_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_:.-]{2,63}$')
OPERATOR_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_@.:-]{0,63}$')
ROLES = ('duty', 'successor')
MAX_FINDING = 1000


def canonical(value):
    """确定性 JSON 编码：键排序、无空白，作为哈希与摘要的唯一输入。"""
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':')).encode('utf-8')


def digest(value):
    return sha256(canonical(value)).hexdigest()


def tier_sha256(profile):
    """在线读取档位（五项策略设置）的内容摘要。"""
    return digest(profile)


def check_chain(records):
    """重算哈希链。返回 ``(是否完整, 错误列表)``，供 CLI 与复演脚本共用。"""
    errors = []
    previous = GENESIS_HASH
    expected_seq = 1
    for record in records:
        seq = record.get('seq')
        if seq != expected_seq:
            errors.append(f'序号不连续：期望 {expected_seq}，实际 {seq}')
        expected_seq += 1
        stored = record.get('hash')
        payload = {k: v for k, v in record.items() if k != 'hash'}
        recomputed = sha256(canonical(payload)).hexdigest()
        if stored != recomputed:
            errors.append(f'第 {seq} 条记录哈希不匹配（内容被改动或序列化不一致）')
        if record.get('prev_hash') != previous:
            errors.append(f'第 {seq} 条记录前驱哈希断链')
        previous = stored or recomputed
    return not errors, errors


def closure_cross_check(closure, records):
    """从结案单出发，核对它引用的发布记录与批准档位。"""
    by_seq = {r.get('seq'): r for r in records}
    errors = []
    publish = by_seq.get(closure.get('publish_seq'))
    if publish is None:
        return False, [f"结案单引用的发布序号 {closure.get('publish_seq')} 不在台账中"]
    if publish.get('hash') != closure.get('publish_hash'):
        errors.append('结案单记录的发布哈希与台账不一致')
    if publish.get('kind') != 'publish':
        errors.append('结案单引用的序号不是发布记录')
    if publish.get('edition') != closure.get('edition'):
        errors.append('结案单与发布记录的代次不一致')
    if publish.get('tier_sha256') != closure.get('tier_sha256'):
        errors.append('结案单与发布记录的档位摘要不一致')
    return not errors, errors


class Ledger:
    """线程安全的只追加哈希链台账。"""

    def __init__(self, instance, state_dir=None):
        self.instance = instance
        self._lock = threading.RLock()
        self._records = []
        self._seq = 0
        self._head = GENESIS_HASH
        self.path = Path(state_dir) / 'audit.jsonl' if state_dir else None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                self._replay()

    def _replay(self):
        for line in self.path.read_text(encoding='utf-8').splitlines():
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            self._records.append(record)
            self._seq = record['seq']
            self._head = record['hash']

    def append(self, kind, **fields):
        with self._lock:
            self._seq += 1
            now = time.time()
            record = {
                'schema': SCHEMA,
                'seq': self._seq,
                'kind': kind,
                'at_unix': round(now, 3),
                'at_iso': datetime.fromtimestamp(now, timezone.utc)
                .isoformat(timespec='milliseconds'),
                'instance': self.instance,
                'prev_hash': self._head,
                **fields,
            }
            record['hash'] = sha256(
                canonical({k: v for k, v in record.items() if k != 'hash'})
            ).hexdigest()
            self._records.append(record)
            self._head = record['hash']
            if self.path is not None:
                with self.path.open('a', encoding='utf-8') as stream:
                    stream.write(json.dumps(record, ensure_ascii=False,
                                            separators=(',', ':')) + '\n')
                    stream.flush()
        return dict(record)

    def records(self):
        with self._lock:
            return [dict(record) for record in self._records]

    def head(self):
        with self._lock:
            return {'seq': self._seq, 'hash': self._head}

    def chain_view(self):
        return {'schema': SCHEMA, 'instance': self.instance,
                'head_seq': self._seq, 'head_hash': self._head,
                'records': self.records()}

    def _find(self, kind, **match):
        with self._lock:
            for record in self._records:
                if record['kind'] == kind and all(record.get(k) == v for k, v in match.items()):
                    return dict(record)
        return None

    def _find_all(self, kind, **match):
        with self._lock:
            return [dict(r) for r in self._records
                    if r['kind'] == kind and all(r.get(k) == v for k, v in match.items())]

    def require_approval(self, approval_id):
        if not isinstance(approval_id, str) or not APPROVAL_ID_RE.fullmatch(approval_id):
            raise Problem(400, 'invalid_approval_id', '批准文件号格式无效')
        approval = self._find('approval', approval_id=approval_id)
        if approval is None:
            raise Problem(404, 'approval_not_found', f'查无批准文件：{approval_id}')
        return approval

    def approval_document(self, record):
        return {
            'schema': SCHEMA,
            'approval_id': record['approval_id'],
            'operator': record['operator'],
            'role': record['role'],
            'tier': record['tier'],
            'tier_sha256': record['tier_sha256'],
            'note': record.get('note', ''),
            'created_at': record['at_iso'],
            'record_seq': record['seq'],
            'record_hash': record['hash'],
        }

    def publish_document(self, record):
        if record is None:
            return None
        return {
            'schema': SCHEMA,
            'approval_id': record['approval_id'],
            'operator': record['operator'],
            'role': record['role'],
            'edition': record['edition'],
            'profile': record['profile'],
            'tier_sha256': record['tier_sha256'],
            'expected': record.get('expected'),
            'effective_at': record['at_iso'],
            'record_seq': record['seq'],
            'record_hash': record['hash'],
            'instance': record['instance'],
        }

    def attempt_document(self, record):
        return {
            'approval_id': record['approval_id'],
            'operator': record['operator'],
            'at': record['at_iso'],
            'error_code': record.get('error_code'),
            'message': record.get('message'),
            'record_seq': record['seq'],
            'record_hash': record['hash'],
        }

    def closure_document(self, record):
        if record is None:
            return None
        return {
            'schema': SCHEMA,
            'closure_id': record['closure_id'],
            'approval_id': record['approval_id'],
            'operator': record['operator'],
            'role': record['role'],
            'finding': record.get('finding', ''),
            'edition': record['edition'],
            'tier_sha256': record['tier_sha256'],
            'publish_seq': record['publish_seq'],
            'publish_hash': record['publish_hash'],
            'closed_at': record['at_iso'],
            'record_seq': record['seq'],
            'record_hash': record['hash'],
            'instance': record['instance'],
        }

    def publish_for(self, approval_id):
        return self._find('publish', approval_id=approval_id)

    def attempts_for(self, approval_id):
        return self._find_all('publish_attempt', approval_id=approval_id)

    def closure_for(self, approval_id):
        return self._find('close', approval_id=approval_id)

    def approvals_for_tier(self, tier_hash, exclude=None):
        with self._lock:
            result = [dict(r) for r in self._records
                      if r['kind'] == 'approval' and r['tier_sha256'] == tier_hash]
        return [r for r in result if r['approval_id'] != exclude]

    def id_exists(self, kind, field, value):
        return self._find(kind, **{field: value}) is not None


def validate_identity(operator, role=None):
    if not isinstance(operator, str) or not OPERATOR_RE.fullmatch(operator):
        raise Problem(400, 'invalid_operator', '操作身份标识格式无效')
    if role is not None and role not in ROLES:
        raise Problem(400, 'invalid_role', f'角色只能是 {"/".join(ROLES)}')


def create_approval(service, body):
    """登记一份批准文件（批准的是完整五项档位，摘要固定）。"""
    if not isinstance(body, dict):
        raise Problem(400, 'invalid_json', 'JSON 正文应为对象')
    approval_id = body.get('approval_id')
    operator = body.get('operator')
    role = body.get('role', 'duty')
    note = body.get('note', '')
    validate_identity(operator, role)
    if not isinstance(approval_id, str) or not APPROVAL_ID_RE.fullmatch(approval_id or ''):
        raise Problem(400, 'invalid_approval_id', '批准文件号需为 3..64 位字母数字及 _:.-')
    if not isinstance(note, str) or len(note) > MAX_FINDING:
        raise Problem(400, 'invalid_note', f'备注最长 {MAX_FINDING} 字')
    settings = Settings.parse(body.get('tier'))
    ledger = service.audit
    if ledger.id_exists('approval', 'approval_id', approval_id):
        raise Problem(409, 'approval_exists', f'批准文件 {approval_id} 已登记')
    record = ledger.append('approval', approval_id=approval_id, operator=operator,
                           role=role, tier=settings.public(),
                           tier_sha256=tier_sha256(settings.public()), note=note)
    return {'approval': ledger.approval_document(record)}


def publish_approved(service, body):
    """凭批准文件和操作身份执行在线发布。

    身份、档位摘要、批准状态全部在台账侧校验；发布仍走 Gate 的代次乐观锁，
    所以并发同值批准只有一个能拿到新代次。成功记录在响应写出之前落台账，
    因此“客户端没收到发布响应”不影响事后按批准身份查证。
    """
    if not isinstance(body, dict):
        raise Problem(400, 'invalid_json', 'JSON 正文应为对象')
    allowed = {'expected', 'profile', 'approval_id', 'operator', 'role', 'note'}
    missing = {'expected', 'profile', 'approval_id', 'operator'} - body.keys()
    if missing or not body.keys() <= allowed:
        raise Problem(400, 'invalid_approval_publish',
                      '批准发布需含 expected/profile/approval_id/operator，可选 role')
    expected = body['expected']
    if type(expected) is not int:
        raise Problem(400, 'invalid_expected', 'expected 必须是整数生效代次')
    operator = body['operator']
    role = body.get('role', 'duty')
    validate_identity(operator, role)
    ledger = service.audit
    approval = ledger.require_approval(body['approval_id'])

    if approval['operator'] != operator:
        ledger.append('publish_attempt', approval_id=approval['approval_id'],
                      operator=operator, role=role, expected=expected,
                      tier_sha256=approval['tier_sha256'], outcome='denied',
                      error_code='approval_identity_mismatch',
                      message='批准文件属于另一操作身份')
        raise Problem(403, 'approval_identity_mismatch',
                      '该批准文件属于另一操作身份，不能代行发布')
    if ledger.publish_for(approval['approval_id']) is not None:
        raise Problem(409, 'approval_already_used',
                      '该批准文件已对应一次成功发布，不得重复使用；请走新批准')
    if ledger.closure_for(approval['approval_id']) is not None:
        raise Problem(409, 'approval_closed', '该批准已办结，不能再凭它发布')

    settings = Settings.parse(body['profile'])
    tier = settings.public()
    if tier_sha256(tier) != approval['tier_sha256']:
        raise Problem(400, 'approval_tier_mismatch',
                      '提交的读取档位与批准文件载明的五项设置不一致')

    try:
        result = service.gate.change(expected, settings=settings)
    except Problem as exc:
        ledger.append('publish_attempt', approval_id=approval['approval_id'],
                      operator=operator, role=role, expected=expected,
                      tier_sha256=approval['tier_sha256'], outcome='denied',
                      error_code=exc.code, message=str(exc))
        raise

    publish = ledger.append('publish', approval_id=approval['approval_id'],
                            operator=operator, role=role, expected=expected,
                            edition=result['edition'], profile=result['profile'],
                            tier_sha256=approval['tier_sha256'])
    service.readlog.append('activation', edition=result['edition'], outcome='publish',
                           approval_id=approval['approval_id'], operator=operator,
                           audit_seq=publish['seq'])
    return {**result,
            'approval': ledger.approval_document(approval),
            'audit_publish': ledger.publish_document(publish)}


def close_approval(service, approval_id, body):
    """接班人对已证实生效的批准出具结案单（幂等：重复办结交回原单）。"""
    if not isinstance(body, dict):
        raise Problem(400, 'invalid_json', 'JSON 正文应为对象')
    operator = body.get('operator')
    role = body.get('role', 'successor')
    finding = body.get('finding', '')
    closure_id = body.get('closure_id')
    validate_identity(operator, role)
    if role != 'successor':
        raise Problem(403, 'successor_required', '办结只能由接班身份（role=successor）执行')
    if not isinstance(finding, str) or len(finding) > MAX_FINDING:
        raise Problem(400, 'invalid_finding', f'核对结论最长 {MAX_FINDING} 字')
    if closure_id is not None and (
            not isinstance(closure_id, str) or not APPROVAL_ID_RE.fullmatch(closure_id)):
        raise Problem(400, 'invalid_closure_id', '结案单号格式无效')
    ledger = service.audit
    approval = ledger.require_approval(approval_id)
    existing = ledger.closure_for(approval_id)
    if existing is not None:
        return {'idempotent': True, 'closure': ledger.closure_document(existing),
                'gate': service.gate.status()}
    publish = ledger.publish_for(approval_id)
    if publish is None:
        raise Problem(409, 'approval_not_effective',
                      '台账中没有该批准的成功发布记录，不能办结')
    if closure_id is None:
        closure_id = f"CL-{publish['seq']:04d}-{publish['hash'][:8]}"
    if ledger.id_exists('close', 'closure_id', closure_id):
        raise Problem(409, 'closure_exists', f'结案单号 {closure_id} 已存在')
    closure = ledger.append('close', closure_id=closure_id,
                           approval_id=approval_id, operator=operator, role='successor',
                           finding=finding, edition=publish['edition'],
                           tier_sha256=publish['tier_sha256'],
                           publish_seq=publish['seq'], publish_hash=publish['hash'])
    service.readlog.append('closure', edition=publish['edition'], outcome='closed',
                            approval_id=approval_id, operator=operator,
                            closure_id=closure_id, audit_seq=closure['seq'])
    return {'idempotent': False, 'closure': ledger.closure_document(closure),
            'gate': service.gate.status()}


def _capabilities(approval, publish, closure, query_operator, query_role,
                   edition_in_history):
    is_owner = query_operator == approval['operator']
    actions = [
        {'action': 'read_pages', 'allowed': True, 'method': 'GET',
         'path': '/api/pages/{shelf}/{page}',
         'reason': '任何值班/接班身份都可从 HTTP 入口读取并自行核对整页摘要'},
        {'action': 'query_state', 'allowed': True, 'method': 'GET',
         'path': '/api/state', 'reason': '可查当前代次、名额、驻留与进程身份'},
        {'action': 'query_events', 'allowed': True, 'method': 'GET',
         'path': '/api/events?limit=256', 'reason': '可查最近 256 条阶段事件'},
        {'action': 'verify_approval', 'allowed': True, 'method': 'GET',
         'path': '/api/audit/verify?approval=<批准号>&operator=<身份>',
         'reason': '核对为只读操作；本次查询身份会追加一条 verify 台账记录'},
    ]
    if closure is not None:
        actions += [
            {'action': 'close_approval', 'allowed': False, 'method': 'POST',
             'path': f"/api/approvals/{approval['approval_id']}/close",
             'reason': f"该批准已由 {closure['operator']} 办结（{closure['closure_id']}）"},
            {'action': 'publish_against_approval', 'allowed': False, 'method': 'POST',
             'path': '/api/profile/publish',
             'reason': '批准已办结，不能再凭这份批准发布；需要调档请走新批准文件'},
        ]
    elif publish is not None:
        actions.append({'action': 'close_approval',
                        'allowed': query_role == 'successor', 'method': 'POST',
                        'path': f"/api/approvals/{approval['approval_id']}/close",
                        'reason': ('已有生效发布证据，接班身份可出具结案单'
                                   if query_role == 'successor'
                                   else '当前是值班身份；办结需由接班身份执行')})
        actions.append({'action': 'publish_against_approval', 'allowed': False,
                        'method': 'POST', 'path': '/api/profile/publish',
                        'reason': f"该批准已用于代次 {publish['edition']} 的成功发布"
                                  f"（{publish['effective_at']}），重复使用会被拒绝；"
                                  '不要凭旧操作直接复原，先核对台账'})
    else:
        actions.append({'action': 'close_approval', 'allowed': False, 'method': 'POST',
                        'path': f"/api/approvals/{approval['approval_id']}/close",
                        'reason': '尚无成功发布记录，不能办结；可先查明失败原因'})
        actions.append({'action': 'publish_against_approval',
                        'allowed': is_owner and query_role == 'duty',
                        'method': 'POST', 'path': '/api/profile/publish',
                        'reason': ('批准持有人本人（duty 角色）可按批准档位发布'
                                   if is_owner and query_role == 'duty'
                                   else '只有批准文件载明的操作身份本人可以凭此批准发布')})
    actions.append({'action': 'restore_old_edition', 'allowed': False, 'method': 'POST',
                    'path': '/api/profile/restore',
                    'reason': ('核对通道不做复原；且原代次已滚出最近 24 代历史窗口，'
                               '旧操作不能作为复原入口' if not edition_in_history
                               else '核对只取证、不改配置；如确需复原须另走 restore 并记录新代次')})
    return actions


def verify_approval(service, approval_id, operator, role='duty'):
    """按批准文件号 + 操作身份生成核对报告（并把本次查询记入台账）。"""
    validate_identity(operator, role)
    ledger = service.audit
    approval_record = ledger.require_approval(approval_id)
    approval = ledger.approval_document(approval_record)
    publish_record = ledger.publish_for(approval_id)
    publish = ledger.publish_document(publish_record)
    attempts = [ledger.attempt_document(a) for a in ledger.attempts_for(approval_id)]
    closure_record = ledger.closure_for(approval_id)
    closure = ledger.closure_document(closure_record)
    gate = service.gate.status()

    published_edition = publish['edition'] if publish else None
    edition_in_history = bool(
        publish and any(item['edition'] == published_edition for item in gate['history']))
    same_value = []
    for other in ledger.approvals_for_tier(approval['tier_sha256'], exclude=approval_id):
        other_pub = ledger.publish_for(other['approval_id'])
        same_value.append({
            'approval_id': other['approval_id'],
            'operator': other['operator'],
            'role': other['role'],
            'created_at': other['at_iso'],
            'effective': other_pub is not None,
            'edition': other_pub['edition'] if other_pub else None,
            'effective_at': other_pub['at_iso'] if other_pub else None,
            'record_hash': other_pub['hash'] if other_pub else None,
            'denied_attempts': [a['error_code']
                                for a in ledger.attempts_for(other['approval_id'])],
        })

    report = {
        'schema': 'marlwindow/handoff-verify/v1',
        'instance': service.process.token,
        'approval': approval,
        'query': {'operator': operator, 'role': role,
                  'is_owner': operator == approval['operator']},
        'effective': publish is not None,
        'publish': publish,
        'denied_attempts': attempts,
        'closure': closure,
        'current': {
            'edition': gate['edition'],
            'profile': gate['profile'],
            'approved_tier_active': gate['profile'] == approval['tier'],
            'published_edition_in_history': edition_in_history,
            'generations_since_publish': (gate['edition'] - published_edition
                                          if published_edition is not None else None),
        },
        'same_value_approvals': same_value,
        'capabilities': _capabilities(approval, publish, closure, operator, role,
                                    edition_in_history),
        'guardrails': {'verification_read_only': True,
                       'audit_ledger_bounded': False,
                       'edition_history_window': 24,
                       'event_window': 256},
        'ledger_head_before_query': ledger.head(),
    }
    verification = ledger.append('verify', approval_id=approval_id, operator=operator,
                                  role=role, effective=publish is not None,
                                  edition=published_edition,
                                  closure_id=closure['closure_id'] if closure else None)
    report['verification_record'] = {'seq': verification['seq'],
                                     'hash': verification['hash'],
                                     'at_iso': verification['at_iso']}
    return report


def dossier(service, approval_id):
    """交回另一台值班机的完整档案：批准文件 + 发布/拒入记录 + 结案单。"""
    ledger = service.audit
    record = ledger.require_approval(approval_id)
    return {
        'schema': SCHEMA,
        'instance': service.process.token,
        'approval': ledger.approval_document(record),
        'publish': ledger.publish_document(ledger.publish_for(approval_id)),
        'attempts': [ledger.attempt_document(a) for a in ledger.attempts_for(approval_id)],
        'closure': ledger.closure_document(ledger.closure_for(approval_id)),
        'chain_head': ledger.head(),
    }


# --------------------------------------------------------------------------- #
# 接班机命令行：python3 -m marlwindow.audit verify --url ... --approval ...
# --------------------------------------------------------------------------- #

def _http_json(url, method='GET', body=None):
    data = None
    headers = {'Accept': 'application/json'}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode('utf-8')
        headers['Content-Type'] = 'application/json'
    request = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=8) as response:
            return response.status, json.loads(response.read().decode('utf-8'))
    except HTTPError as exc:
        try:
            payload = json.loads(exc.read().decode('utf-8'))
        except (ValueError, UnicodeDecodeError):
            payload = {'error': 'http_error', 'message': str(exc)}
        return exc.code, payload
    except URLError as exc:
        raise SystemExit(f'无法连接值班服务 {url}：{exc.reason}') from exc


def _print_report(report, chain_ok, chain_errors):
    approval = report['approval']
    query = report['query']
    print('=== 垩窗 · 批准身份核对（r010 交接）===')
    print(f"批准文件 : {approval['approval_id']}")
    print(f"批准身份 : {approval['operator']}（{approval['role']}）  登记于 {approval['created_at']}")
    print(f"档位摘要 : {approval['tier_sha256']}")
    print(f"查询身份 : {query['operator']}（{query['role']}）  是批准人本人: {'是' if query['is_owner'] else '否'}")
    if report['effective']:
        pub = report['publish']
        print(f"当时是否生效 : 是 —— 发布记录 seq={pub['record_seq']} 代次 {pub['edition']}")
        print(f"生效时间     : {pub['effective_at']}（实例 {pub['instance'][:12]}…）")
        print(f"发布记录哈希 : {pub['record_hash']}")
    else:
        print('当时是否生效 : 否 —— 台账中没有该批准身份的成功发布记录')
        for attempt in report['denied_attempts']:
            print(f"  拒入记录   : {attempt['at']} {attempt['error_code']} {attempt['message']}")
    current = report['current']
    print(f"当前代次     : {current['edition']}；距该发布 {current['generations_since_publish']} 代；"
          f"原代次仍在 24 代窗口: {'是' if current['published_edition_in_history'] else '否（已滚动）'}；"
          f"批准档位当前仍在生效: {'是' if current['approved_tier_active'] else '否'}")
    if report['closure']:
        closure = report['closure']
        print(f"结案单       : {closure['closure_id']}，{closure['operator']} 于 {closure['closed_at']} 办结")
        print(f"结案依据     : 发布 seq={closure['publish_seq']} hash={closure['publish_hash'][:16]}… "
              f"代次 {closure['edition']}")
        if closure.get('finding'):
            print(f"核对结论     : {closure['finding']}")
    else:
        print('结案单       : 无（批准保持待核状态）')
    for other in report['same_value_approvals']:
        verdict = f"已生效代次 {other['edition']} @ {other['effective_at']}" if other['effective'] \
            else f"未生效（拒入 {','.join(other['denied_attempts']) or '无记录'}）"
        print(f"同值批准     : {other['approval_id']} / {other['operator']} —— {verdict}")
    print('该身份当前可执行:')
    for action in report['capabilities']:
        mark = '✓' if action['allowed'] else '×'
        print(f"  [{mark}] {action['action']:<26} {action['reason']}")
    print(f"哈希链核对   : {'完整' if chain_ok else '异常：' + '；'.join(chain_errors)}")
    print(f"核对记录     : seq={report['verification_record']['seq']} "
          f"hash={report['verification_record']['hash'][:16]}… 已追加台账")


def cli_verify(args):
    base = args.url.rstrip('/')
    status, state = _http_json(f'{base}/api/state')
    if status != 200:
        raise SystemExit(f'/api/state 返回 {status}：{state}')
    query = urlencode({'approval': args.approval, 'operator': args.operator,
                       'role': args.role})
    status, report = _http_json(f'{base}/api/audit/verify?{query}')
    if status != 200:
        raise SystemExit(f'核对请求失败 {status}：{report}')
    status, chain_view = _http_json(f'{base}/api/audit/chain')
    if status != 200:
        raise SystemExit(f'台账链获取失败 {status}：{chain_view}')
    chain_ok, chain_errors = check_chain(chain_view['records'])
    # 本次复演要求不重启，故发布记录所属实例必须等于当前 /api/state 实例。
    pub_instance = report['publish']['instance'] if report['publish'] else None
    if pub_instance is not None and pub_instance != state['process']['instance']:
        chain_errors.append('发布记录所属实例与当前 /api/state 实例不一致（发生过重启或连错节点）')
        chain_ok = False
    _print_report(report, chain_ok, chain_errors)
    if args.out:
        Path(args.out).write_text(json.dumps(
            {'report': report, 'chain': chain_view,
             'chain_ok': chain_ok, 'chain_errors': chain_errors},
            ensure_ascii=False, indent=2), encoding='utf-8')
        print(f'核对结果已写入 {args.out}')
    if not chain_ok:
        return 3
    if args.expect == 'effective' and not report['effective']:
        print('期望与结果不符：该批准未生效', file=sys.stderr)
        return 2
    if args.expect == 'none' and report['effective']:
        print('期望与结果不符：该批准实际已生效', file=sys.stderr)
        return 2
    return 0


def cli_bundle(args):
    directory = Path(args.round_dir)
    chain_path = directory / 'chain.json'
    chain_view = json.loads(chain_path.read_text(encoding='utf-8'))
    records = chain_view['records']
    ok, errors = check_chain(records)
    print(f'台账 {len(records)} 条记录，哈希链：{"完整" if ok else "断裂"}')
    for error in errors:
        print('  ! ' + error)
    for dossier_path in sorted(directory.glob('dossier-*.json')):
        dossier = json.loads(dossier_path.read_text(encoding='utf-8'))
        approval = dossier['approval']
        for doc, key in ((approval, 'record_hash'),):
            if not any(r.get('hash') == doc[key] for r in records):
                errors.append(f'{dossier_path.name}: 批准记录哈希不在链中')
        if dossier['publish']:
            if not any(r.get('hash') == dossier['publish']['record_hash'] for r in records):
                errors.append(f'{dossier_path.name}: 发布记录哈希不在链中')
        if dossier['closure']:
            cross_ok, cross_errors = closure_cross_check(dossier['closure'], records)
            errors.extend(f'{dossier_path.name}: {e}' for e in cross_errors)
            print(f"结案单 {dossier['closure']['closure_id']} 交叉核对："
                  f"{'通过' if cross_ok else '失败'}")
        print(f"档案 {dossier_path.name}: 批准 {approval['approval_id']} / "
              f"发布={'代次' + str(dossier['publish']['edition']) if dossier['publish'] else '无'} / "
              f"办结={dossier['closure']['closure_id'] if dossier['closure'] else '无'}")
    ok = not errors
    print('离线证据核对：' + ('全部通过' if ok else '存在问题'))
    return 0 if ok else 3


def main(argv=None):
    parser = argparse.ArgumentParser(description='垩窗批准身份交接核对')
    sub = parser.add_subparsers(dest='command', required=True)
    verify = sub.add_parser('verify', help='对在线值班节点按批准文件+操作身份核对')
    verify.add_argument('--url', default='http://127.0.0.1:8063')
    verify.add_argument('--approval', required=True)
    verify.add_argument('--operator', required=True)
    verify.add_argument('--role', choices=ROLES, default='duty')
    verify.add_argument('--out')
    verify.add_argument('--expect', choices=('effective', 'none'),
                        help='脚本化断言：期望该批准是否有成功发布')
    bundle = sub.add_parser('bundle', help='离线核对复演交回的证据目录')
    bundle.add_argument('--round-dir', required=True)
    args = parser.parse_args(argv)
    if args.command == 'verify':
        return cli_verify(args)
    if args.command == 'bundle':
        return cli_bundle(args)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
