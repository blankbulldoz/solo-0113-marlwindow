import os
from pathlib import Path
from time import monotonic
from uuid import uuid4


class Process:
    def __init__(self):
        self.token = uuid4().hex
        self.started = monotonic()

    def status(self):
        info = {'pid': os.getpid(), 'instance': self.token,
                'uptime_ms': int((monotonic() - self.started) * 1000),
                'threads': None, 'rss_kib': None, 'fds': None, 'read_calls': None,
                'physical_read_bytes': None, 'cpu_ticks': None}
        base = Path('/proc/self')
        fields = {'Threads': 'threads', 'VmRSS': 'rss_kib', 'syscr': 'read_calls',
                  'read_bytes': 'physical_read_bytes'}
        for filename in ('status', 'io'):
            try:
                for line in (base / filename).read_text().splitlines():
                    key, _, value = line.partition(':')
                    if key in fields:
                        info[fields[key]] = int(value.split()[0])
            except OSError:
                continue
        try:
            info['fds'] = len(list((base / 'fd').iterdir()))
            stat = (base / 'stat').read_text().rsplit(')', 1)[1].split()
            info['cpu_ticks'] = int(stat[11]) + int(stat[12])
        except OSError:
            pass
        return info
