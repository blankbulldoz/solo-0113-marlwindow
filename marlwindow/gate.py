from collections import deque
from contextlib import contextmanager
from threading import Condition
from time import monotonic

from marlwindow.editions import Editions
from marlwindow.errors import Problem, undelivered


class Gate:
    def __init__(self, settings, resident):
        self._cv = Condition()
        self._editions = Editions(settings)
        self._resident = resident
        self._waiting = deque()
        self._active = 0

    def _enter(self, deadline):
        with self._cv:
            if deadline is not None and monotonic() >= deadline:
                raise undelivered()
            edition, profile = self._editions.active()
            if not self._waiting and self._active < profile.workers:
                self._active += 1
                return edition, profile
            if len(self._waiting) >= profile.queue or profile.wait_ms == 0:
                raise Problem(503, 'queue_full', '没有可用的还原名额')
            marker = object()
            self._waiting.append(marker)
            wait_expires = monotonic() + profile.wait_ms / 1000
            try:
                while True:
                    now = monotonic()
                    if deadline is not None and now >= deadline:
                        raise undelivered()
                    remaining = wait_expires - now
                    if remaining <= 0:
                        raise Problem(503, 'queue_expired', '等待还原名额超时')
                    if deadline is not None:
                        remaining = min(remaining, deadline - now)
                    edition, profile = self._editions.active()
                    if self._waiting[0] is marker and self._active < profile.workers:
                        self._active += 1
                        return edition, profile
                    self._cv.wait(remaining)
            finally:
                self._waiting.remove(marker)
                self._cv.notify_all()

    @contextmanager
    def admit(self, deadline=None):
        edition, profile = self._enter(deadline)
        try:
            yield edition, profile
        finally:
            with self._cv:
                self._active -= 1
                self._cv.notify_all()

    def change(self, expected, *, settings=None, target=None):
        with self._cv:
            if settings is None:
                _, effective = self._editions.restore(expected, target)
            else:
                _, effective = self._editions.publish(expected, settings)
            self._resident.resize(effective.resident_bytes)
            self._cv.notify_all()
            return self._state()

    def _state(self):
        return {**self._editions.status(), 'active': self._active, 'waiting': len(self._waiting)}

    def status(self):
        with self._cv:
            return self._state()
