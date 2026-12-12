from dataclasses import dataclass
from time import monotonic, sleep

from marlwindow.archive import Archive
from marlwindow.errors import Problem, undelivered
from marlwindow.expand import inflate
from marlwindow.gate import Gate
from marlwindow.readlog import ReadLog
from marlwindow.process import Process
from marlwindow.resident import Resident
from marlwindow.settings import Settings
from marlwindow.slices import window


def millis(start):
    return round((monotonic() - start) * 1000, 2)


def check_deadline(deadline):
    if deadline is not None and monotonic() >= deadline:
        raise undelivered()


def gap_pause(gap_ms, deadline):
    if deadline is None:
        sleep(gap_ms / 1000)
        return
    remaining = deadline - monotonic()
    if remaining <= gap_ms / 1000:
        sleep(max(remaining, 0))
        raise undelivered()
    sleep(gap_ms / 1000)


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
    deadline: float | None


class Service:
    def __init__(self, root):
        self.archive = Archive(root)
        settings = Settings()
        self.resident = Resident(settings.resident_bytes)
        self.gate = Gate(settings, self.resident)
        self.readlog = ReadLog()
        self.process = Process()

    def restore(self, name, number, header, deadline_ms=None):
        request = self.readlog.begin()
        started = monotonic()
        deadline = started + deadline_ms / 1000 if deadline_ms is not None else None
        edition = queue_ms = read_ms = expand_ms = None
        outcome = 'internal_error'
        try:
            page = self.archive.page(name, number)
            start, end, partial = window(header, page.size)
            with self.gate.admit(deadline) as (edition, profile):
                queue_ms = millis(started)
                key = (name, number)
                data = self.resident.get(key)
                cached = data is not None
                if not cached:
                    stage = monotonic()
                    if profile.read_gap_ms:
                        gap_pause(profile.read_gap_ms, deadline)
                    packed = self.archive.read(name, page)
                    read_ms = millis(stage)
                    stage = monotonic()
                    data = inflate(page, packed, self.archive.dictionaries)
                    expand_ms = millis(stage)
                    self.resident.accept(key, data)
                check_deadline(deadline)
                outcome = 'hit' if cached else 'expanded'
                return Reading(request, edition, cached, memoryview(data)[start:end], page.sha256,
                               start, page.size, partial, deadline)
        except Problem as exc:
            outcome = exc.code
            raise
        finally:
            self.readlog.append('prepare', request=request, shelf=name, page=number, edition=edition,
                               outcome=outcome, queue_ms=queue_ms, read_ms=read_ms,
                               expand_ms=expand_ms, elapsed_ms=millis(started),
                               deadline_ms=deadline_ms)

    def snapshot(self):
        return {'gate': self.gate.status(), 'resident': self.resident.status(),
                'process': self.process.status(), 'totals': self.readlog.status(1)['totals']}
