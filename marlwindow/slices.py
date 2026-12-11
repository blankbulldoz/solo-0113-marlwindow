import re

from marlwindow.errors import Problem

BYTES = re.compile(r'bytes=([0-9]{1,10})-([0-9]{1,10})?')


def window(header, size):
    if header is None:
        return 0, size, False
    match = BYTES.fullmatch(header)
    if match:
        start = int(match[1])
        end = int(match[2]) + 1 if match[2] else size
        if 0 <= start < end <= size:
            return start, end, True
    raise Problem(416, 'invalid_range', '只接受页内的单一闭合或开放末端字节范围')
