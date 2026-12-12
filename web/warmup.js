import {cell, post} from './api.js';

const form = document.querySelector('#warmup-form');
const output = document.querySelector('#warmup-result');
const tbody = document.querySelector('#warmup-jobs');
const pageStates = {queued:'等待', running:'还原中', ready:'已预热', hit:'已是命中', missing:'缺页',
  unresident:'未驻留', rejected:'被拒', cancelled:'已取消'};

function renderJobs(overview) {
  document.querySelector('#warmup-active').textContent = overview.active_jobs;
  tbody.replaceChildren();
  if (!overview.jobs.length) {
    const empty = cell(tbody.insertRow(), '暂无预热作业。提交卷和页号后，此处会显示每页的真实驻留状态。');
    empty.colSpan = 5;
    return;
  }
  for (const job of overview.jobs.slice().reverse()) {
    for (const page of job.pages) {
      const row = tbody.insertRow();
      cell(row, job.id);
      cell(row, `${page.shelf} / ${page.page}`);
      const state = cell(row, pageStates[page.state] ?? page.state);
      state.title = page.code ?? '';
      cell(row, page.edition);
      const action = row.insertCell();
      if (job.state === 'running') {
        const button = document.createElement('button');
        button.className = 'link';
        button.type = 'button';
        button.textContent = '取消作业';
        button.addEventListener('click', async () => {
          button.disabled = true;
          try {
            const result = await post(`/api/warmup/${job.id}/cancel`, {id: job.id});
            output.textContent = `作业 ${job.id} 已请求取消，当前状态：${result.state === 'cancelled' ? '已取消' : '收尾中'}`;
          } catch (error) {
            output.textContent = error.message;
            button.disabled = false;
          }
        });
        action.append(button);
      }
    }
  }
}

export function renderWarmup(state) {
  renderJobs(state.warmup);
}

export function setupWarmup(refresh) {
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const lines = form.querySelector('textarea').value.split('\n').map(line => line.trim()).filter(Boolean);
    const pages = [];
    try {
      for (const line of lines) {
        const [shelf, raw] = line.split('/').map(part => part?.trim());
        const page = Number(raw);
        if (!shelf || !Number.isInteger(page) || page < 0) {
          throw new Error(`目标格式应为 卷/页号，例如 mosaic/0，收到：${line}`);
        }
        pages.push({shelf, page});
      }
      if (!pages.length) throw new Error('至少填写一个预热目标。');
    } catch (error) {
      output.textContent = error.message;
      return;
    }
    const button = form.querySelector('button');
    button.disabled = true;
    try {
      const job = await post('/api/warmup', {pages});
      output.textContent = `已提交预热作业 ${job.id}，共 ${job.pages.length} 页；状态每 1.8 秒刷新。`;
      form.querySelector('textarea').value = '';
      await refresh();
    } catch (error) {
      output.textContent = error.message;
    } finally {
      button.disabled = false;
    }
  });
}
