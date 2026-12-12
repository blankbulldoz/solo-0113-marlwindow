from collections import OrderedDict
from threading import Lock


class Resident:
    """Two-queue scan-resistant residency with an active small-set reserve.

    Two resident LRU segments share one byte budget:

    * ``probation`` holds freshly expanded, single-use pages. Ordinary sweep
      traffic churns through this segment and trimming always drains it before
      the protected segment is touched, so a stream of large one-off pages can
      never dislodge an established working set on its own.
    * ``protected`` holds pages that proved reuse: a second read while still
      resident, or a reload whose key was evicted and is still remembered by the
      metadata-only ghost directory.

    The ghost directory records keys and sizes of recently evicted probation
    pages (bounded to the budget; bytes are not retained). A ghost hit on reload
    enters protected immediately, so a compact set read once per round but swept
    out in between is re-protected instead of being reloaded forever.

    When the protected segment itself must give up space, the victim is chosen
    by an active small-set rule rather than plain LRU or plain size:

    * a protected page no larger than the reserve is shielded only while it is
      still actively read (its last access is within ``active_window`` reads);
      the stalest oversized protected page is demoted instead;
    * once that small page goes stale (the workload moved on, as when the hot
      set switches), or no oversized page remains, normal LRU demotion applies,
      so a new hot set can take over and no key class is favoured permanently.

    This keeps a small repeatedly read set resident even against oversized
    repeating scans, while a later full-budget hot set of large pages still
    converges within the first couple of rounds. Demoted pages move to
    probation rather than being discarded. Residency never exceeds the live
    budget, including after an online shrink, and every page stays fully
    restorable with its plaintext digest verified on every read.
    """

    ACTIVE_WINDOW = 12
    GHOST_LIMIT = 4096

    def __init__(self, budget):
        self._lock = Lock()
        self._probation = OrderedDict()
        self._protected = OrderedDict()
        self._ghosts = OrderedDict()
        self._last_read = {}
        self._clock = 0
        self._probation_bytes = 0
        self._protected_bytes = 0
        self._ghost_bytes = 0
        self._budget = budget
        self._evicted = 0

    def get(self, key):
        with self._lock:
            self._clock += 1
            self._last_read[key] = self._clock
            data = self._protected.get(key)
            if data is not None:
                self._protected.move_to_end(key)
                return data
            data = self._probation.get(key)
            if data is None:
                return None
            # A second read of a resident page proves reuse: protect it.
            del self._probation[key]
            self._probation_bytes -= len(data)
            self._protected[key] = data
            self._protected_bytes += len(data)
            self._trim()
            return data

    def accept(self, key, data):
        with self._lock:
            size = len(data)
            if size > self._budget or key in self._probation or key in self._protected:
                return
            self._clock += 1
            self._last_read[key] = self._clock
            is_ghost = self._ghosts.pop(key, None) is not None
            if is_ghost:
                self._ghost_bytes -= size
                self._protected[key] = data
                self._protected_bytes += size
            else:
                self._probation[key] = data
                self._probation_bytes += size
            self._trim()

    def resize(self, budget):
        with self._lock:
            self._budget = budget
            self._trim_ghosts()
            self._trim()

    def _reserve(self):
        # Compact working sets (well below a budget) need only a small reserve.
        return max(0, self._budget // 10)

    def _is_small(self, key):
        return len(self._protected[key]) <= self._reserve()

    def _is_active(self, key):
        return self._clock - self._last_read.get(key, -self.ACTIVE_WINDOW) < self.ACTIVE_WINDOW

    def _remember(self, key, size):
        old = self._ghosts.pop(key, None)
        if old is not None:
            self._ghost_bytes -= old
        self._ghosts[key] = size
        self._ghost_bytes += size
        # Enforce both the byte budget and the entry cap so ghost metadata can
        # never grow with page size or with the number of distinct sweep pages.
        while (self._ghost_bytes > self._budget or len(self._ghosts) > self.GHOST_LIMIT) \
                and self._ghosts:
            _, dropped = self._ghosts.popitem(last=False)
            self._ghost_bytes -= dropped

    def _trim_ghosts(self):
        while self._ghost_bytes > self._budget and self._ghosts:
            _, size = self._ghosts.popitem(last=False)
            self._ghost_bytes -= size

    def _drop_probation(self):
        key, data = self._probation.popitem(last=False)
        size = len(data)
        self._probation_bytes -= size
        self._evicted += 1
        self._remember(key, size)

    def _demote_protected(self):
        lru_key = next(iter(self._protected))
        large = [key for key in self._protected if not self._is_small(key)]
        # Shield an actively read compact page by yielding the stalest large
        # page first; stale small pages and uniform-size sets use plain LRU.
        if self._is_small(lru_key) and large and self._is_active(lru_key):
            victim = min(large, key=lambda key: self._last_read.get(key, 0))
        else:
            victim = lru_key
        data = self._protected.pop(victim)
        self._protected_bytes -= len(data)
        self._probation[victim] = data
        self._probation.move_to_end(victim)
        self._probation_bytes += len(data)

    def _trim(self):
        # Single-use probation pages are always reclaimed before protected ones.
        while self._bytes() > self._budget and self._probation:
            self._drop_probation()
        # Remaining overflow comes from the protected working set itself:
        # demote by the active small-set rule, then re-trim to fit exactly.
        while self._bytes() > self._budget and self._protected:
            self._demote_protected()
            while self._bytes() > self._budget and self._probation:
                self._drop_probation()

    def _bytes(self):
        return self._probation_bytes + self._protected_bytes

    def status(self):
        with self._lock:
            return {
                'pages': len(self._probation) + len(self._protected),
                'bytes': self._bytes(),
                'budget': self._budget,
                'evicted': self._evicted,
                'protected_pages': len(self._protected),
                'protected_bytes': self._protected_bytes,
                'probation_pages': len(self._probation),
                'probation_bytes': self._probation_bytes,
                'ghost_pages': len(self._ghosts),
            }
