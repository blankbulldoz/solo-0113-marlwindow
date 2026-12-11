import {cell, post} from './api.js';
const body = document.querySelector('#dictionaries');
const output = document.querySelector('#dictionary-result');

function brief(digest) {
  return `${digest.slice(0, 12)}…`;
}

export function renderDictionaries(list) {
  body.replaceChildren();
  for (const item of list) {
    const row = body.insertRow();
    const digest = cell(row, brief(item.digest));
    digest.title = item.digest;
    cell(row, `${(item.bytes / 1024).toFixed(1)} KiB`);
    cell(row, `${item.pages} 页 · ${item.shelves.join('、')}`);
    const state = document.createElement('span');
    state.className = item.withdrawn ? 'tone halt' : 'tone';
    state.textContent = item.withdrawn
      ? (item.drained ? '已撤出 · 已排空' : `已撤出 · 在途 ${item.active}`)
      : '服务中';
    row.insertCell().append(state);
    cell(row, item.active);
    const button = document.createElement('button');
    button.className = 'link';
    button.type = 'button';
    button.textContent = item.withdrawn ? '重新开放' : '撤出';
    button.dataset.action = item.withdrawn ? 'reopen' : 'withdraw';
    button.dataset.digest = item.digest;
    row.insertCell().append(button);
  }
}

export function setupDictionaries(refresh) {
  body.addEventListener('click', async event => {
    const button = event.target.closest('button[data-action]');
    if (!button) return;
    button.disabled = true;
    try {
      const state = await post(`/api/dictionaries/${button.dataset.action}`, {digest: button.dataset.digest});
      output.textContent = state.withdrawn
        ? (state.drained ? `字典 ${brief(state.digest)} 已撤出，在途读取已排空`
                         : `字典 ${brief(state.digest)} 已撤出，等待 ${state.active} 个在途读取按原承诺终结`)
        : `字典 ${brief(state.digest)} 已重新开放，关联页恢复交付`;
    } catch (error) {
      output.textContent = error.message;
    } finally {
      refresh();
    }
  });
}
