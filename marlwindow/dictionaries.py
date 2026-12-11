from hashlib import sha256


def load_dictionaries(root):
    loaded = {}
    for path in sorted(root.glob('*.dict')):
        with path.open('rb') as stream:
            data = stream.read(32769)
        digest = sha256(data).hexdigest()
        if not 1 <= len(data) <= 32768 or digest != path.stem:
            raise ValueError('字典内容与文件名摘要不一致')
        loaded[digest] = data
    return loaded
