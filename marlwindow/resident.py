from collections import OrderedDict
from threading import Lock


class Resident:
    def __init__(self, budget):
        self._lock = Lock()
        self._pages = OrderedDict()
        self._bytes = 0
        self._budget = budget
        self._evicted = 0

    def get(self, key):
        with self._lock:
            data = self._pages.get(key)
            if data is not None:
                self._pages.move_to_end(key)
            return data

    def accept(self, key, data):
        with self._lock:
            if len(data) > self._budget or key in self._pages:
                return
            self._pages[key] = data
            self._bytes += len(data)
            self._trim()

    def resize(self, budget):
        with self._lock:
            self._budget = budget
            self._trim()

    def evict_shelf(self, name):
        """换源后淘汰该卷的已展开字节；在途读取持有的 memoryview 不受影响。"""
        with self._lock:
            keys = [key for key in self._pages if key[0] == name]
            for key in keys:
                data = self._pages.pop(key)
                self._bytes -= len(data)
            return len(keys)

    def _trim(self):
        while self._bytes > self._budget:
            _, data = self._pages.popitem(last=False)
            self._bytes -= len(data)
            self._evicted += 1

    def status(self):
        with self._lock:
            return {'pages': len(self._pages), 'bytes': self._bytes,
                    'budget': self._budget, 'evicted': self._evicted}
