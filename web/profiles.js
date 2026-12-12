import {post} from './api.js';
const publish = document.querySelector('#publish');
const restore = document.querySelector('#restore');
const output = document.querySelector('#policy-result');
const scopeSelect = document.querySelector('#policy-scope');
const shelfSelect = document.querySelector('#shelf');
const editionLine = document.querySelector('#edition');
const publishButton = document.querySelector('#publish-button');
let gate = null;
let scope = 'global';
let seen, base, dirty = false, previous = '';

function scopeOptions(current) {
  const options = [['global', `全局 · 代次 ${current.edition} · 冷读 ${current.profile.read_gap_ms}ms`]];
  for (const [name, entry] of Object.entries(current.shelves ?? {})) {
    const kind = entry.scope === 'shelf' ? '局部换档' : '继承全局';
    options.push([name, `${name} · ${kind}代次 ${entry.edition} · 冷读 ${entry.profile.read_gap_ms}ms`]);
  }
  return options;
}

function currentEntry() {
  if (!gate) return null;
  return scope === 'global' ? gate : (gate.shelves?.[scope] ?? gate);
}

function scopeLabel() {
  return scope === 'global' ? '全局' : `卷 ${scope}`;
}

function fillFields(profile) {
  for (const [key, value] of Object.entries(profile)) publish.elements[key].value = value;
}

function renderHistory(entry) {
  const signature = `${scope}:${entry.history.map(item => item.edition).join(',')}`;
  if (previous === signature) return;
  previous = signature;
  const select = restore.elements.target;
  const prior = select.value;
  select.replaceChildren(...entry.history.filter(item => item.edition !== entry.edition).reverse()
    .map(item => new Option(`代次 ${item.edition}`, item.edition)));
  if ([...select.options].some(option => option.value === prior)) select.value = prior;
  restore.querySelector('button').disabled = !select.length;
}

export function renderProfile(nextGate) {
  gate = nextGate;
  const options = scopeOptions(gate);
  const signature = options.map(([value]) => value).join('|');
  if (scopeSelect.dataset.signature !== signature) {
    scopeSelect.replaceChildren(...options.map(([value, label]) => new Option(label, value)));
    scopeSelect.dataset.signature = signature;
  }
  if (!options.some(([value]) => value === scope)) scope = 'global';
  scopeSelect.value = scope;

  const entry = currentEntry();
  const source = scope === 'global' ? '全局策略'
    : entry.scope === 'shelf' ? `${scope} 的局部策略` : `${scope} 继承全局策略`;
  editionLine.textContent = `${source} · 生效代次 ${entry.edition} · 已接纳读取延用入场设定`;
  publishButton.textContent = scope === 'global' ? '发布到当前进程（全局）' : `发布局部档到卷 ${scope}`;

  if (!dirty && seen !== entry.edition) {
    fillFields(entry.profile);
    base = entry.edition;
  }
  seen = entry.edition;
  renderHistory(entry);
}

function setScope(value, {syncShelf = true} = {}) {
  scope = value;
  dirty = false;
  seen = null;
  previous = '';
  if (gate) renderProfile(gate);
  if (syncShelf && shelfSelect && value !== 'global'
      && [...shelfSelect.options].some(option => option.value === value)
      && shelfSelect.value !== value) {
    shelfSelect.value = value;
    shelfSelect.dispatchEvent(new Event('change'));
  }
}

export function setupProfile(refresh) {
  scopeSelect.addEventListener('change', () => setScope(scopeSelect.value));
  if (shelfSelect) {
    shelfSelect.addEventListener('change', () => {
      if ([...scopeSelect.options].some(option => option.value === shelfSelect.value)
          && shelfSelect.value !== scope) {
        setScope(shelfSelect.value, {syncShelf: false});
      }
    });
  }
  publish.addEventListener('input', () => { dirty = true; });
  for (const [form, action] of [[publish, 'publish'], [restore, 'restore']]) {
    form.addEventListener('submit', async event => {
      event.preventDefault();
      const fields = Object.fromEntries([...new FormData(form)].map(([k, v]) => [k, Number(v)]));
      const shelf = scope === 'global' ? undefined : scope;
      const payload = action === 'publish'
        ? {expected: base, profile: fields, ...(shelf ? {shelf} : {})}
        : {expected: seen, target: fields.target, ...(shelf ? {shelf} : {})};
      const button = form.querySelector('button');
      button.disabled = true;
      try {
        const state = await post(`/api/profile/${action}`, payload);
        output.textContent = `${scopeLabel()}当前启用代次 ${state.edition}`;
        dirty = false;
        seen = null;
        await refresh();
      } catch (error) {
        output.textContent = error.message;
        dirty = false;
        seen = null;
        await refresh();
      } finally {
        button.disabled = form === restore && !restore.elements.target.length;
      }
    });
  }
}
