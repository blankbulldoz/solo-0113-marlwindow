import {json} from './api.js';

const form = document.querySelector('#handoff-form');
const output = document.querySelector('#handoff-result');

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function kvRow(label, value, tone) {
  const row = el('div', 'hv-row');
  row.append(el('span', 'hv-k', label));
  const valueNode = el('span', `hv-v ${tone || ''}`, value);
  row.append(valueNode);
  return row;
}

function renderReport(report) {
  output.replaceChildren();
  const approval = report.approval;
  const query = report.query;
  const banner = el('div', `hv-banner ${report.effective ? 'ok' : 'miss'}`);
  banner.textContent = report.effective
    ? `该批准身份的发布当时已生效：代次 ${report.publish.edition} · ${report.publish.effective_at}`
    : '该批准身份没有成功发布记录（未生效）';
  output.append(banner);

  const grid = el('div', 'hv-grid');
  grid.append(kvRow('批准文件', approval.approval_id));
  grid.append(kvRow('批准身份', `${approval.operator}（${approval.role}）`));
  grid.append(kvRow('查询身份', `${query.operator}（${query.role}）${query.is_owner ? ' · 批准人本人' : ''}`));
  grid.append(kvRow('档位摘要', approval.tier_sha256.slice(0, 20) + '…'));
  grid.append(kvRow('当前代次', String(report.current.edition)));
  grid.append(kvRow('原代次仍在历史窗口', report.current.published_edition_in_history ? '是' : '否（已滚动）'));
  grid.append(kvRow('批准档位当前生效', report.current.approved_tier_active ? '是' : '否（后来档已生效）'));
  if (report.publish) {
    grid.append(kvRow('发布记录', `seq ${report.publish.record_seq} · ${report.publish.record_hash.slice(0, 16)}…`));
  }
  if (report.closure) {
    const c = report.closure;
    grid.append(kvRow('结案单', `${c.closure_id} · ${c.operator} · ${c.closed_at}`, 'ok'));
  }
  output.append(grid);

  if (report.denied_attempts.length) {
    const box = el('div', 'hv-box');
    box.append(el('h3', null, '拒入 / 失败记录'));
    for (const attempt of report.denied_attempts) {
      box.append(kvRow(attempt.at, `${attempt.error_code}：${attempt.message}`));
    }
    output.append(box);
  }

  if (report.same_value_approvals.length) {
    const box = el('div', 'hv-box');
    box.append(el('h3', null, '同值批准的身份归属（防同值冒认）'));
    const table = el('table', 'hv-table');
    const head = el('thead');
    const headRow = el('tr');
    for (const title of ['批准文件', '操作身份', '是否生效', '代次 / 时间']) {
      headRow.append(el('th', null, title));
    }
    head.append(headRow);
    table.append(head);
    const body = el('tbody');
    for (const other of report.same_value_approvals) {
      const row = el('tr');
      row.append(el('td', null, other.approval_id));
      row.append(el('td', null, other.operator));
      row.append(el('td', other.effective ? 'tone' : 'hv-miss', other.effective ? '已生效' : `未生效（${other.denied_attempts.join(',') || '无记录'}）`));
      row.append(el('td', null, other.effective ? `代次 ${other.edition} · ${other.effective_at}` : '—'));
      body.append(row);
    }
    table.append(body);
    box.append(table);
    output.append(box);
  }

  const actions = el('div', 'hv-box');
  actions.append(el('h3', null, `身份 ${query.operator} 当前可执行`));
  const list = el('ul', 'hv-actions');
  for (const action of report.capabilities) {
    const item = el('li', action.allowed ? 'allowed' : 'denied');
    const mark = el('span', 'hv-mark', action.allowed ? '✓' : '×');
    const body = el('div');
    body.append(el('strong', null, action.action));
    body.append(el('span', 'hv-reason', action.reason));
    item.append(mark, body);
    list.append(item);
  }
  actions.append(list);
  output.append(actions);

  const foot = el('p', 'hv-foot',
    `核对记录 seq ${report.verification_record.seq} · 哈希链由 /api/audit/chain 可独立重算；`
    + '本面板只发起只读核对，不触发复原或发布。');
  output.append(foot);
}

export function setupHandoff() {
  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    const data = new FormData(form);
    const query = new URLSearchParams({
      approval: data.get('approval'), operator: data.get('operator'), role: data.get('role'),
    });
    const button = form.querySelector('button');
    button.disabled = true;
    output.textContent = '正在按批准身份核对台账…';
    try {
      const report = await json(`/api/audit/verify?${query.toString()}`);
      renderReport(report);
    } catch (error) {
      output.replaceChildren(el('p', 'error', `核对失败：${error.message}`));
    } finally {
      button.disabled = false;
    }
  });
}
