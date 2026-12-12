from dataclasses import dataclass
from time import monotonic, sleep

from marlwindow.errors import Problem
from marlwindow.expand import inflate
from marlwindow.gate import Gate
from marlwindow.readlog import ReadLog
from marlwindow.process import Process
from marlwindow.resident import Resident
from marlwindow.settings import Settings
from marlwindow.slices import window
from marlwindow.sources import SourceRegistry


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
    source_id: str = ''
    source_generation: int = 1


class Service:
    def __init__(self, root):
        self.sources = SourceRegistry(root)
        # 兼容直接使用 service.archive 的模块与核对脚本：归档面由来源登记处提供。
        self.archive = self.sources
        settings = Settings()
        self.resident = Resident(settings.resident_bytes)
        self.gate = Gate(settings, self.resident)
        self.readlog = ReadLog()
        self.process = Process()

    def restore(self, name, number, header):
        request = self.readlog.begin()
        started = monotonic()
        edition = queue_ms = read_ms = expand_ms = None
        source_id = ''
        source_generation = 1
        outcome = 'internal_error'
        try:
            # 查页时即钉住本次读取的介质与来源代次：换源提升新指针后，已排队
            # 或已入场的读取仍使用旧 Medium 对象直到终结，不会跨介质拼接物理区间。
            source, source_generation = self.sources.pin(name)
            source_id = source.source_id
            page = source.archive.page(name, number)
            start, end, partial = window(header, page.size)
            with self.gate.admit() as (edition, profile):
                queue_ms = millis(started)
                key = (name, number)
                data = self.resident.get(key)
                cached = data is not None
                if not cached:
                    stage = monotonic()
                    if profile.read_gap_ms:
                        sleep(profile.read_gap_ms / 1000)
                    packed = source.archive.read(name, page)
                    read_ms = millis(stage)
                    stage = monotonic()
                    data = inflate(page, packed, source.archive.dictionaries)
                    expand_ms = millis(stage)
                    self.resident.accept(key, data)
                outcome = 'hit' if cached else 'expanded'
                return Reading(request, edition, cached, memoryview(data)[start:end], page.sha256,
                               start, page.size, partial, source_id, source_generation)
        except Problem as exc:
            outcome = exc.code
            raise
        finally:
            self.readlog.append('prepare', request=request, shelf=name, page=number, edition=edition,
                               outcome=outcome, queue_ms=queue_ms, read_ms=read_ms,
                               expand_ms=expand_ms, elapsed_ms=millis(started),
                               source_id=source_id, source_generation=source_generation)

    def snapshot(self):
        return {'gate': self.gate.status(), 'resident': self.resident.status(),
                'process': self.process.status(), 'sources': self.sources.status(),
                'totals': self.readlog.status(1)['totals']}
