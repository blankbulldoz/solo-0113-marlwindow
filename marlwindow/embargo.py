from collections import Counter
from threading import Lock

from marlwindow.errors import Problem


class Embargo:
    """按字典摘要撤出交付：撤出后新到的关联读取被拒绝，已登记的在途读取按原承诺终结。"""

    def __init__(self):
        self._lock = Lock()
        self._withdrawn = set()
        self._active = Counter()

    def enter(self, digest):
        if digest is None:
            return
        with self._lock:
            if digest in self._withdrawn:
                raise Problem(423, 'dictionary_withdrawn', '字典已撤出，关联页暂停交付正文')
            self._active[digest] += 1

    def leave(self, digest):
        if digest is None:
            return
        with self._lock:
            if self._active[digest] > 1:
                self._active[digest] -= 1
            else:
                self._active.pop(digest, None)

    def withdraw(self, digest):
        with self._lock:
            if digest in self._withdrawn:
                raise Problem(409, 'already_withdrawn', '字典已处于撤出状态')
            self._withdrawn.add(digest)

    def reopen(self, digest):
        with self._lock:
            if digest not in self._withdrawn:
                raise Problem(409, 'not_withdrawn', '字典未在撤出状态')
            self._withdrawn.discard(digest)

    def status(self, digest):
        with self._lock:
            active = self._active.get(digest, 0)
            return {'withdrawn': digest in self._withdrawn, 'active': active,
                    'drained': active == 0}
