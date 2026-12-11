export async function request(path, options) {
  const response = await fetch(path, options);
  if (!response.ok) {
    const problem = await response.json().catch(() => ({}));
    throw new Error(problem.message || `服务返回 ${response.status}`);
  }
  return response;
}
export async function json(path) { return (await request(path)).json(); }
export async function post(path, value) {
  return (await request(path, {method: 'POST', headers: {'Content-Type':'application/json'}, body:JSON.stringify(value)})).json();
}
export function cell(row, value) {
  const element = row.insertCell();
  element.textContent = value ?? '—';
  return element;
}
