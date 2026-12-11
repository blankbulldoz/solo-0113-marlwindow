import {cell, json, request} from './api.js';
const shelf = document.querySelector('#shelf');
const form = document.querySelector('#read-form');
const output = document.querySelector('#read-result');
let revision = 0;

async function reload() {
  const mine = ++revision;
  const data = await json(`/api/shelves/${shelf.value}`);
  if (revision !== mine) return;
  document.querySelector('#shelf-summary').textContent = `${data.pages.length} 页 · 卷内地址 ${data.extent.toLocaleString()} 字节`;
  const tbody = document.querySelector('#pages');
  tbody.replaceChildren();
  for (const page of data.pages) {
    const row = tbody.insertRow();
    cell(row,page.number); cell(row,page.logical.toLocaleString()); cell(row,`${(page.size/1024).toLocaleString()} KiB`);
    const dict = cell(row,page.dictionary ? page.dictionary.slice(0,10) : '—');
    if (page.dictionary) dict.title = page.dictionary;
    const button = document.createElement('button');
    button.className = 'link'; button.type = 'button'; button.textContent = '选取';
    button.setAttribute('aria-label', `选取第 ${page.number} 页`);
    button.addEventListener('click', () => {form.elements.page.value = page.number; form.elements.page.focus();});
    row.insertCell().append(button);
  }
  form.elements.page.value = data.pages[0]?.number ?? '';
}

export async function setupShelves() {
  const shelves = await json('/api/shelves');
  shelf.replaceChildren(...shelves.map(({name}) => new Option(name, name)));
  shelf.addEventListener('change', () => reload().catch(error => {output.textContent = error.message;}));
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const {page,start,end} = Object.fromEntries(new FormData(form));
    if (end && !start) {output.textContent = '指定末字节时也要填写起点。'; return;}
    const button = form.querySelector('button');
    button.disabled = true;
    try {
      const response = await request(`/api/pages/${shelf.value}/${page}`, {headers: start ? {Range:`bytes=${start}-${end}`} : {}});
      const bytes = await response.arrayBuffer();
      const fields = ['X-Read-Id', 'X-Edition', 'X-Page-SHA256'].map(key => response.headers.get(key));
      let verdict = '范围已收齐';
      if (response.status === 200) {
        if (globalThis.crypto?.subtle) {
          const verified = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),n=>n.toString(16).padStart(2,'0')).join('');
          verdict = verified === fields[2] ? '整页摘要一致' : '整页摘要不一致';
        } else { verdict = '整页已收齐，浏览器环境未开放摘要计算'; }
      }
      output.textContent = `${verdict} · ${bytes.byteLength.toLocaleString()} 字节 · 请求 ${fields[0]} · 代次 ${fields[1]}`;
    } catch(error) {output.textContent = error.message;} finally {button.disabled = false;}
  });
  await reload();
}
