import {post} from './api.js';
const publish = document.querySelector('#publish');
const restore = document.querySelector('#restore');
const output = document.querySelector('#policy-result');
let seen, base, dirty = false, previous = '';

export function renderProfile(gate) {
  document.querySelector('#edition').textContent = `生效代次 ${gate.edition} · 已接纳读取延用入场设定`;
  if (!dirty && seen !== gate.edition) {
    for (const [key,value] of Object.entries(gate.profile)) publish.elements[key].value = value;
    base = gate.edition;
  }
  seen = gate.edition;
  const signature = gate.history.map(item=>item.edition).join(',');
  if(previous === signature) return;
  previous = signature;
  const select = restore.elements.target;
  const prior = select.value;
  select.replaceChildren(...gate.history.filter(item=>item.edition !== seen).reverse().map(item=>new Option(`代次 ${item.edition}`,item.edition)));
  if ([...select.options].some(option=>option.value===prior)) select.value = prior;
  restore.querySelector('button').disabled = !select.length;
}

export function setupProfile(refresh) {
  publish.addEventListener('input', () => {dirty = true;});
  for (const [form, action] of [[publish,'publish'], [restore,'restore']]) {
    form.addEventListener('submit', async event => {
      event.preventDefault();
      const fields = Object.fromEntries([...new FormData(form)].map(([k,v])=>[k,Number(v)]));
      const payload = action === 'publish' ? {expected:base, profile:fields} : {expected:seen, target:fields.target};
      const button = form.querySelector('button');
      button.disabled = true;
      try {
        const state = await post(`/api/profile/${action}`,payload);
        output.textContent = `当前启用代次 ${state.edition}`;
        dirty = false; seen = null;
        await refresh();
      } catch(error) {
        output.textContent = error.message;
        dirty = false; seen = null;
        await refresh();
      } finally {button.disabled = form === restore && !restore.elements.target.length;}
    });
  }
}
