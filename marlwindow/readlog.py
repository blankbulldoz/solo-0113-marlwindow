from collections import Counter, deque
from itertools import count
from threading import Lock


class ReadLog:
    def __init__(self):
        self._lock = Lock()
        self._ids = count(1)
        self._events = deque(maxlen=256)
        self._counts = Counter()

    def begin(self):
        with self._lock:
            return next(self._ids)

    def append(self, stage, **detail):
        with self._lock:
            self._events.append({'stage': stage, **detail})
            self._counts[stage] += 1
            if 'outcome' in detail:
                self._counts[detail['outcome']] += 1

    def status(self, limit=40):
        with self._lock:
            return {'totals': dict(self._counts), 'events': list(self._events)[-limit:]}
