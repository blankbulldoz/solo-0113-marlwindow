import {json, post} from './api.js';

function short(value) {
  return value ? value.slice(0, 12) : '—';
}

export function renderSourceState(state) {
  const box = document.querySelector('#source-current');
  if (!box || !state || !state.sources) return;
  box.replaceChildren();
  for (const shelf of state.sources.shelves) {
    const line = document.createElement('div');
    line.className = 'source-line';
    const name = document.createElement('span');
    name.className = 'tone';
    name.textContent = `${shelf.name} · 接续代次 ${shelf.generation}`;
    const meta = document.createElement('span');
    meta.className = 'source-meta';
    meta.textContent = `${shelf.root} · 清单 ${short(shelf.manifest_sha256)}` +
      (shelf.pack ? ` · ${shelf.pack.name} ${short(shelf.pack.sha256)}` : '');
    line.append(name, meta);
    box.append(line);
  }
}

export function setupSourceSwitch(refresh) {
  const select = document.querySelector('#source-shelf');
  const form = document.querySelector('#source-form');
  const output = document.querySelector('#source-result');
  if (!select || !form) return;
  json('/api/shelves').then(shelves => {
    select.replaceChildren(...shelves.map(({name}) => new Option(name, name)));
  }).catch(error => { output.textContent = error.message; });
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const path = form.elements.path.value.trim();
    const button = form.querySelector('button');
    button.disabled = true;
    output.textContent = '正在加载候选介质并逐页冷验全部压缩片，未通过会拒绝上线…';
    try {
      const result = await post(`/api/shelves/${encodeURIComponent(select.value)}/source`, {path});
      const source = result.source;
      output.textContent = `已接续 ${result.shelf}（代次 ${result.generation}）：核验 ${source.verified_pages.length} 页；` +
        `来源 ${source.root}；清单 ${source.manifest_sha256.slice(0, 16)}；` +
        `${source.pack.name} ${source.pack.sha256.slice(0, 16)}…`;
      form.elements.path.value = '';
      await refresh();
    } catch (error) {
      output.textContent = `换源被拒绝，当前来源未改变：${error.message}`;
      await refresh().catch(() => {});
    } finally {
      button.disabled = false;
    }
  });
}
