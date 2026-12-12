import {json} from './api.js';
import {setupShelves} from './shelves.js';
import {renderProfile,setupProfile} from './profiles.js';
import {renderState,renderEvents} from './telemetry.js';
import {renderSourceState,setupSourceSwitch} from './sources.js';
const status = document.querySelector('#connection');
const failure = document.querySelector('#failure');
let pending;

function fail(error) {
  status.textContent = '连接中断'; status.classList.add('bad');
  failure.hidden = false; failure.textContent = error.message;
}
function refresh() {
  if (pending) return pending;
  pending = Promise.all([json('/api/state'),json('/api/events?limit=22')]).then(([state, log]) => {
    renderState(state); renderProfile(state.gate); renderEvents(log.events); renderSourceState(state);
    status.textContent = '服务在线'; status.classList.remove('bad'); failure.hidden = true;
  }).catch(fail).finally(() => {pending = null;});
  return pending;
}
document.querySelector('#refresh').addEventListener('click',refresh);
setupProfile(refresh);
setupSourceSwitch(refresh);
setupShelves().catch(fail);
refresh();
setInterval(refresh,1800);
