import {cell} from './api.js';
const labels = {hit:'驻留命中', expanded:'完成解包', sent:'写入连接', send_aborted:'发送中断', publish:'发布策略', restore:'复原策略', unverified_page:'核验未通过', absent_page:'页缺失', invalid_range:'范围无效', queue_full:'还原名额已满', queue_expired:'等待超时', unknown_shelf:'卷未登记', media_unavailable:'介质暂不可读', internal_error:'内部错误', switched:'在线换源成功', source_page_unverified:'备用压缩片未核验', source_identity_mismatch:'清单/字典归属不符', source_medium_invalid:'备用介质无效', source_generation_conflict:'来源代次冲突'};
function text(id, value) {document.querySelector(`#${id}`).textContent = value;}

export function renderState(state) {
  const {gate, resident, process} = state;
  text('instance', `进程 ${process.pid} · 实例 ${process.instance.slice(0,10)}`);
  text('active', `${gate.active} / ${gate.profile.workers}`);
  text('waiting', `${gate.waiting} / ${gate.profile.queue}`);
  text('resident', `${resident.pages} 页 · ${Math.round(resident.bytes/1024).toLocaleString()} KiB`);
  text('rss', process.rss_kib == null ? '未采集' : `${(process.rss_kib/1024).toFixed(1)} MiB`);
  text('sample-time', `采样于 ${new Date().toLocaleTimeString('zh-CN',{hour12:false})}`);
}
export function renderEvents(events) {
  const body = document.querySelector('#events');
  body.replaceChildren();
  if (!events.length) {
    const empty = cell(body.insertRow(), '暂无请求。读取一页或发布策略后，此处会出现记录。');
    empty.colSpan = 8;
    return;
  }
  for (const event of events.slice().reverse()) {
    const row = body.insertRow();
    cell(row,event.request);
    let location = null;
    if (event.shelf != null) {
      location = event.stage === 'source_switch'
        ? `${event.shelf} · 换源${event.generation ? ` → 代次 ${event.generation}` : ''}`
        : `${event.shelf} / ${event.page}`;
    }
    cell(row, location); cell(row,event.edition);
    const label = document.createElement('span'); label.className = 'tone'; label.textContent = labels[event.outcome] ?? '未分类';
    row.insertCell().append(label);
    for (const key of ['queue_ms','read_ms','expand_ms','elapsed_ms']) cell(row,event[key] == null ? null : `${event[key]} ms`);
  }
}
