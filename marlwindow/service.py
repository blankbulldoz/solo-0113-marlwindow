from dataclasses import dataclass
from time import monotonic, sleep

from marlwindow.archive import Archive
from marlwindow.errors import Problem
from marlwindow.expand import inflate
from marlwindow.gate import Gate
from marlwindow.process import Process
from marlwindow.readlog import ReadLog
from marlwindow.recovery import plan_recovery
from marlwindow.resident import Resident
from marlwindow.settings import Settings
from marlwindow.slices import window


def millis(start):
    return round((monotonic() - start) * 1000, 2)


@dataclass(frozen=True)
class Reading:
    request: int
    edition: int
    cached: bool
    body: memoryview
    sha256: str
    start: int
    size: int
    partial: bool


class Service:
    def __init__(self, root):
        self.archive = Archive(root)
        settings = Settings()
        self.resident = Resident(settings.resident_bytes)
        self.gate = Gate(settings, self.resident)
        self.readlog = ReadLog()
        self.process = Process()

    def load_verified(self, name, page, request):
        """取一页已核验明文，复用闸口入场与驻留契约；页级事件记入同一读号。

        返回 (明文 bytes, 是否驻留命中, 入场代次)。坏页抛出 422/503 且不进驻留。
        """
        started = monotonic()
        edition = queue_ms = read_ms = expand_ms = None
        outcome = 'internal_error'
        try:
            with self.gate.admit() as (edition, profile):
                queue_ms = millis(started)
                key = (name, page.number)
                data = self.resident.get(key)
                cached = data is not None
                if not cached:
                    stage = monotonic()
                    if profile.read_gap_ms:
                        sleep(profile.read_gap_ms / 1000)
                    packed = self.archive.read(name, page)
                    read_ms = millis(stage)
                    stage = monotonic()
                    data = inflate(page, packed, self.archive.dictionaries)
                    expand_ms = millis(stage)
                    self.resident.accept(key, data)
                outcome = 'hit' if cached else 'expanded'
                return data, cached, edition
        except Problem as exc:
            outcome = exc.code
            raise
        finally:
            self.readlog.append('prepare', request=request, shelf=name, page=page.number,
                               edition=edition, outcome=outcome, queue_ms=queue_ms,
                               read_ms=read_ms, expand_ms=expand_ms, elapsed_ms=millis(started))

    def restore(self, name, number, header):
        request = self.readlog.begin()
        started = monotonic()
        try:
            page = self.archive.page(name, number)
            start, end, partial = window(header, page.size)
        except Problem as exc:
            # 入场前失败（缺页、非法 Range）没有页级事件，在此补一条，保持读号可追踪；
            # 入场后的排队与核验失败已由 load_verified 记录，避免重复计数。
            self.readlog.append('prepare', request=request, shelf=name, page=number,
                               edition=None, outcome=exc.code, elapsed_ms=millis(started))
            raise
        data, cached, edition = self.load_verified(name, page, request)
        return Reading(request, edition, cached, memoryview(data)[start:end], page.sha256,
                       start, page.size, partial)

    def recovery(self, name, body):
        return plan_recovery(self, name, body)

    def snapshot(self):
        return {'gate': self.gate.status(), 'resident': self.resident.status(),
                'process': self.process.status(), 'totals': self.readlog.status(1)['totals']}
