"""可观察、可取消的页预热。

预热作业在后台逐个把已核验的明文页推进驻留，与前台还原共享同一个闸口名额，
因此不会绕开拥塞控制。每个页只有真正驻留后才会报告 ready；缺页、被拒、
取消或超过驻留额度的页一律保持未驻留状态，绝不报告为命中准备好。
"""
from dataclasses import dataclass, field
from itertools import count
from threading import Event, Lock, Thread
from time import monotonic, sleep

from marlwindow.errors import Problem
from marlwindow.expand import inflate
from marlwindow.gate import AdmissionCancelled
from marlwindow.timing import millis

QUEUED = 'queued'
RUNNING = 'running'
READY = 'ready'
HIT = 'hit'
MISSING = 'missing'
UNRESIDENT = 'unresident'
REJECTED = 'rejected'
CANCELLED = 'cancelled'

MAX_BATCH = 64
HISTORY_JOBS = 32


@dataclass
class WarmPage:
    shelf: str
    page: int
    state: str = QUEUED
    code: str | None = None
    edition: int | None = None

    def public(self):
        return {'shelf': self.shelf, 'page': self.page, 'state': self.state,
                'code': self.code, 'edition': self.edition}


@dataclass
class WarmJob:
    id: int
    pages: list
    state: str = 'running'
    created_ms: int = field(default_factory=lambda: int(monotonic() * 1000))
    cancel: Event = field(default_factory=Event)
    thread: object = None

    def public(self):
        return {'id': self.id, 'state': self.state, 'created_ms': self.created_ms,
                'pages': [item.public() for item in self.pages]}


class WarmupManager:
    def __init__(self, archive, gate, resident, readlog):
        self._archive = archive
        self._gate = gate
        self._resident = resident
        self._readlog = readlog
        self._lock = Lock()
        self._ids = count(1)
        self._jobs = {}
        self._recent = []
        self._active = 0

    def submit(self, targets):
        if (not isinstance(targets, list) or not targets or len(targets) > MAX_BATCH
                or any(not isinstance(item, dict) for item in targets)):
            raise Problem(400, 'invalid_warmup', '预热目标需为非空的卷/页列表，单次最多 64 页')
        pages = []
        seen = set()
        for item in targets:
            shelf, number = item.get('shelf'), item.get('page')
            if (not isinstance(shelf, str) or not isinstance(number, int)
                    or isinstance(number, bool) or not 0 <= number <= 999999999):
                raise Problem(400, 'invalid_warmup', '预热目标的卷名或页号无效')
            if (shelf, number) in seen:
                raise Problem(400, 'invalid_warmup', '同一预热作业内不能重复提交相同页')
            seen.add((shelf, number))
            pages.append(WarmPage(shelf, number))
        with self._lock:
            job = WarmJob(next(self._ids), pages)
            job.thread = Thread(target=self._run, args=(job,), daemon=True,
                                name=f'warmup-{job.id}')
            self._jobs[job.id] = job
            self._recent.append(job.id)
            if len(self._recent) > HISTORY_JOBS:
                expired = self._recent.pop(0)
                self._jobs.pop(expired, None)
            self._active += 1
            job.thread.start()
            return job.public()

    def cancel(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise Problem(404, 'unknown_warmup', '没有该预热作业')
            if job.state == 'running':
                job.cancel.set()
        return self.job(job_id)

    def job(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise Problem(404, 'unknown_warmup', '没有该预热作业')
            return job.public()

    def overview(self):
        with self._lock:
            recent = [self._jobs[job_id].public() for job_id in self._recent
                      if job_id in self._jobs]
            return {'active_jobs': self._active, 'jobs': recent[-10:]}

    def _run(self, job):
        try:
            for item in job.pages:
                if job.cancel.is_set():
                    with self._lock:
                        if item.state == QUEUED:
                            item.state = CANCELLED
                    if item.state == CANCELLED:
                        self._record(job, item, CANCELLED, None)
                    continue
                with self._lock:
                    if item.state != QUEUED:
                        continue
                    item.state = RUNNING
                try:
                    self._process(job, item)
                except Exception as exc:
                    # 后台作业不能让线程静默死亡：当前页记为被拒，后续页继续预热。
                    code = exc.code if isinstance(exc, Problem) else 'internal_error'
                    self._finish(job, item, REJECTED, code, item.edition)
        finally:
            with self._lock:
                job.state = 'cancelled' if any(item.state == CANCELLED for item in job.pages) \
                    else 'completed'
                self._active -= 1

    def _process(self, job, item):
        # 先确认页身份：缺页不占用还原名额，也不会被报告为准备好。
        try:
            page = self._archive.page(item.shelf, item.page)
        except Problem as exc:
            self._finish(job, item, MISSING, exc.code, None)
            return
        key = (item.shelf, item.page)
        if self._resident.contains(key):
            self._finish(job, item, HIT, None, None)
            return
        started = monotonic()
        read_ms = expand_ms = None
        try:
            with self._gate.admit(job.cancel) as (edition, profile):
                item.edition = edition
                if self._resident.contains(key):
                    self._finish(job, item, HIT, None, edition, queue_ms=millis(started))
                    return
                stage = monotonic()
                if profile.read_gap_ms:
                    sleep(profile.read_gap_ms / 1000)
                packed = self._archive.read(item.shelf, page)
                read_ms = millis(stage)
                stage = monotonic()
                data = inflate(page, packed, self._archive.dictionaries)
                expand_ms = millis(stage)
                if len(data) > self._resident.budget():
                    # 已核验但超过额度：正常完成核验，绝不驻留、绝不报告 ready。
                    self._finish(job, item, UNRESIDENT, 'over_budget', edition,
                                 queue_ms=millis(started), read_ms=read_ms, expand_ms=expand_ms)
                    return
                self._resident.accept(key, data)
                if not self._resident.contains(key):
                    # 入队后额度被缩减或被 LRU 淘汰：不得把未驻留内容报告为命中。
                    self._finish(job, item, UNRESIDENT, 'evicted', edition,
                                 queue_ms=millis(started), read_ms=read_ms, expand_ms=expand_ms)
                    return
                self._finish(job, item, READY, None, edition,
                             queue_ms=millis(started), read_ms=read_ms, expand_ms=expand_ms)
        except AdmissionCancelled:
            with self._lock:
                if item.state != RUNNING:
                    return
                item.state = CANCELLED
            self._record(job, item, CANCELLED, None)
        except Problem as exc:
            self._finish(job, item, REJECTED, exc.code, item.edition,
                         queue_ms=millis(started), read_ms=read_ms, expand_ms=expand_ms)

    def _finish(self, job, item, state, code, edition, **timing):
        with self._lock:
            item.state = state
            item.code = code
            item.edition = edition
        self._record(job, item, state, code, **timing)

    def _record(self, job, item, outcome, code, **timing):
        self._readlog.append('warmup', request=None, warmup=job.id, shelf=item.shelf,
                             page=item.page, edition=item.edition, outcome=outcome,
                             code=code, **timing)
