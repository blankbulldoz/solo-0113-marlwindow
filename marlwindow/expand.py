from hashlib import sha256
import zlib

from marlwindow.errors import damaged


def inflate(page, data, dictionaries):
    if page.encoding == 'deflate':
        try:
            inflater = (zlib.decompressobj(zdict=dictionaries[page.dictionary])
                        if page.dictionary else zlib.decompressobj())
            data = inflater.decompress(data, page.size + 1)
        except zlib.error as exc:
            raise damaged() from exc
        if not inflater.eof or inflater.unused_data or inflater.unconsumed_tail:
            raise damaged()
    if len(data) != page.size or sha256(data).hexdigest() != page.sha256:
        raise damaged()
    return data
