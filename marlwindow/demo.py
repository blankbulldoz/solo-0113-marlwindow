"""Create deterministic backup packages for a local restore rehearsal."""
import argparse
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
from random import Random
import zlib

from marlwindow.model import Page


def demo_bytes(name, number, size):
    rng = Random(f'marlwindow/{name}/{number}')
    if name == 'kiln':
        return rng.randbytes(size)
    prefix = dictionary('agate' if name == 'mosaic' else 'umber')
    return (prefix * (size // len(prefix) + 1))[:size - 20] + rng.randbytes(20)


def dictionary(label):
    return Random(f'marlwindow/dictionary/{label}').randbytes(8192)


def write_pack(root, name, layout, encodings):
    logical = 0
    entries = []
    with (root / f'{name}.pack').open('wb') as stream:
        for number, size, gap in layout:
            logical += gap
            data = demo_bytes(name, number, size)
            label = encodings(number)
            encoding, digest = 'plain', None
            if label == 'deflate':
                packed, encoding = zlib.compress(data), 'deflate'
            elif label:
                source = dictionary(label)
                digest = sha256(source).hexdigest()
                (root / f'{digest}.dict').write_bytes(source)
                compressor = zlib.compressobj(level=3, zdict=source)
                packed, encoding = compressor.compress(data) + compressor.flush(), 'deflate'
            else:
                packed = data
            entries.append(asdict(Page(number, logical, size, stream.tell(), len(packed),
                                       encoding, digest, sha256(data).hexdigest())))
            stream.write(packed)
            logical += size
    return {'extent': logical, 'pages': entries}


def create(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise ValueError('样本目录必须为空')
    shelves = {
        'mosaic': write_pack(root, 'mosaic', [(0, 32768, 0), (1, 49152, 0), (2, 65536, 0),
                                            (4, 98304, 16384), (5, 65536, 0)],
                             lambda n: 'agate' if n in (0, 1, 4) else 'umber' if n == 2 else None),
        'kiln': write_pack(root, 'kiln', [(n, 1024 * 1024, 0) for n in range(12)],
                           lambda n: 'deflate' if n % 2 else None),
        'ribbon': write_pack(root, 'ribbon', [(n, 2 * 1024 * 1024, 0) for n in range(8)],
                             lambda n: 'umber' if n < 4 else 'deflate'),
    }
    (root / 'shelves.json').write_text(json.dumps({'format': 1, 'shelves': shelves}, indent=2))


def main():
    parser = argparse.ArgumentParser(description='生成固定的垩窗备份包样本')
    parser.add_argument('--out', default='.marlwindow/archive')
    args = parser.parse_args()
    create(args.out)
    print(args.out)


if __name__ == '__main__':
    main()
