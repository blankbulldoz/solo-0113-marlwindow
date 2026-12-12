from dataclasses import dataclass
from time import monotonic, sleep

from marlwindow.archive import Archive
from marlwindow.errors import Problem
from marlwindow.expand import inflate
from marlwindow.gate import Gate
from marlwindow.readlog import ReadLog
from marlwindow.process import Process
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
    scope: str = 'global'


class Service:
    def __init__(self, root):
        self.archive = Archive(root)
        settings = Settings()
        self.resident = Resident(settings.resident_bytes)
        self.gate = Gate(settings, self.resident, shelf_names=list(self.archive.shelves))
        self.readlog = ReadLog()
        self.process = Process()

    def restore(self, name, number, header):
        request = self.readlog.begin()
        started = monotonic()
        edition = queue_ms = read_ms = expand_ms = None
        scope = None
        outcome = 'internal_error'
        try:
            page = self.archive.page(name, number)
            start, end, partial = window(header, page.size)
            with self.gate.admit(name) as admission:
                edition = admission.edition
                scope = admission.scope
                profile = admission.profile
                queue_ms = millis(started)
                key = (name, number)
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
                return Reading(request, edition, cached, memoryview(data)[start:end], page.sha256,
                               start, page.size, partial, scope=admission.scope)
        except Problem as exc:
            outcome = exc.code
            raise
        finally:
            self.readlog.append('prepare', request=request, shelf=name, page=number, edition=edition,
                               scope=scope, outcome=outcome, queue_ms=queue_ms, read_ms=read_ms,
                               expand_ms=expand_ms, elapsed_ms=millis(started))

    def snapshot(self):
        return {'gate': self.gate.status(), 'resident': self.resident.status(),
                'process': self.process.status(), 'totals': self.readlog.status(1)['totals']}
