from dataclasses import asdict, dataclass

from marlwindow.errors import Problem

LIMITS = {'workers': (1, 24), 'queue': (0, 96), 'wait_ms': (0, 2500),
          'read_gap_ms': (0, 300), 'resident_bytes': (0, 64 * 1024 * 1024)}


@dataclass(frozen=True)
class Settings:
    workers: int = 4
    queue: int = 32
    wait_ms: int = 1000
    read_gap_ms: int = 0
    resident_bytes: int = 4 * 1024 * 1024

    def public(self):
        return asdict(self)

    @classmethod
    def parse(cls, values):
        if not isinstance(values, dict) or values.keys() != LIMITS.keys():
            raise Problem(400, 'invalid_profile', '需提交全部五项策略设置')
        for key, value in values.items():
            lower, upper = LIMITS[key]
            if type(value) is not int or not lower <= value <= upper:
                raise Problem(400, 'invalid_profile', f'策略设置超出范围：{key}')
        return cls(**values)
