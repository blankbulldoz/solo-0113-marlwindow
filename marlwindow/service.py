from dataclasses import dataclass
from time import monotonic, sleep

from marlwindow.archive import Archive
from marlwindow.embargo import Embargo
from marlwindow.errors import Problem
from marlwindow.expand import inflate
from marlwindow.gate import Gate
from marlwindow.index import DIGEST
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


class Service:
    def __init__(self, root):
        self.archive = Archive(root)
        settings = Settings()
        self.resident = Resident(settings.resident_bytes)
        self.gate = Gate(settings, self.resident)
        self.embargo = Embargo()
        self.readlog = ReadLog()
        self.process = Process()

    def restore(self, name, number, header):
        request = self.readlog.begin()
        started = monotonic()
        edition = queue_ms = read_ms = expand_ms = None
        outcome = 'internal_error'
        try:
            page = self.archive.page(name, number)
            start, end, partial = window(header, page.size)
            self.embargo.enter(page.dictionary)
            try:
                with self.gate.admit() as (edition, profile):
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
                                   start, page.size, partial)
            finally:
                self.embargo.leave(page.dictionary)
        except Problem as exc:
            outcome = exc.code
            raise
        finally:
            self.readlog.append('prepare', request=request, shelf=name, page=number, edition=edition,
                               outcome=outcome, queue_ms=queue_ms, read_ms=read_ms,
                               expand_ms=expand_ms, elapsed_ms=millis(started))

    def _checked_digest(self, digest):
        if not isinstance(digest, str) or DIGEST.fullmatch(digest) is None:
            raise Problem(400, 'invalid_digest', '字典摘要需为 64 位小写十六进制')
        if digest not in self.archive.dictionaries:
            raise Problem(404, 'unknown_dictionary', '该字典摘要未登记')
        return digest

    def _dictionary_view(self, digest, detail=False):
        references = [{'shelf': shelf.name, 'page': page.number}
                      for shelf in self.archive.shelves.values()
                      for page in shelf.pages.values() if page.dictionary == digest]
        view = {'digest': digest, 'bytes': len(self.archive.dictionaries[digest]),
                'pages': len(references), 'shelves': sorted({ref['shelf'] for ref in references}),
                **self.embargo.status(digest)}
        if detail:
            view['references'] = references
        return view

    def dictionaries(self):
        return [self._dictionary_view(digest) for digest in sorted(self.archive.dictionaries)]

    def dictionary(self, digest):
        return self._dictionary_view(self._checked_digest(digest), detail=True)

    def change_dictionary(self, action, digest):
        checked = self._checked_digest(digest)
        if action == 'withdraw':
            self.embargo.withdraw(checked)
        elif action == 'reopen':
            self.embargo.reopen(checked)
        else:
            raise Problem(404, 'unknown_route', '没有该操作')
        self.readlog.append('embargo', digest=checked, outcome=action)
        return self._dictionary_view(checked, detail=True)

    def snapshot(self):
        return {'gate': self.gate.status(), 'resident': self.resident.status(),
                'process': self.process.status(), 'totals': self.readlog.status(1)['totals'],
                'dictionaries': self.dictionaries()}
