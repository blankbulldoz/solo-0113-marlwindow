"""在线换源：按卷登记不可变介质，校验通过后原子接替。

每个卷（shelf）有自己的活跃介质指针。换源只影响目标卷：

1. 候选介质必须是可加载的归档目录（``shelves.json``、``.dict`` 归属、
   清单界线与压缩片互不重叠，均在 :class:`marlwindow.archive.Archive`
   构造时核验）。
2. 目标卷的清单记录（逻辑范围、明文摘要、逻辑偏移、压缩片物理偏移、
   编码与字典摘要）必须与当前卷完全一致；字典内容按内容摘要归属。
3. 候选卷的每一页都按真实冷读契约解包并核对终点、长度与明文 SHA-256，
   任何压缩片损坏都会在上线前被拒绝。

校验全程不改动活跃指针；只有全部通过后才在锁内提升新介质。已经取到旧
介质引用的读取继续使用旧介质对象直到终结，因此换源不会打断在途读取，也
不会波及其他卷。
"""
from collections import deque
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from threading import Lock, RLock
from time import monotonic

from marlwindow.archive import Archive
from marlwindow.errors import Problem
from marlwindow.expand import inflate


def file_digest(path):
    digest = sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def load_medium(path):
    """加载并做介质级结构核验；失败统一转成换源拒绝问题。"""
    if not isinstance(path, str) or not path.strip():
        raise Problem(400, 'invalid_source_request', '需要提供备用介质目录 path')
    root = Path(path).expanduser()
    try:
        resolved = root.resolve(strict=True)
    except OSError as exc:
        raise Problem(400, 'source_medium_invalid', f'备用介质目录不存在：{path}') from exc
    if not resolved.is_dir():
        raise Problem(400, 'source_medium_invalid', '备用来源必须是归档目录')
    if not (resolved / 'shelves.json').is_file():
        raise Problem(400, 'source_medium_invalid', '备用介质缺少 shelves.json 清单')
    try:
        manifest_bytes = (resolved / 'shelves.json').read_bytes()
        archive = Archive(resolved)
    except (ValueError, OSError) as exc:
        raise Problem(400, 'source_medium_invalid',
                      f'备用介质清单或字典无法通过归属核验：{exc}') from exc
    manifest_digest = sha256(manifest_bytes).hexdigest()
    source_id = 'src-' + sha256(f'{resolved}\x00{manifest_digest}'.encode('utf-8')).hexdigest()[:16]
    medium_id = 'med-' + manifest_digest[:16]
    return Medium(source_id, medium_id, str(resolved), manifest_digest, archive)


@dataclass(frozen=True)
class Medium:
    """一个只读、不可变的备份介质根目录。"""

    source_id: str
    medium_id: str
    root: str
    manifest_digest: str
    archive: Archive

    def public(self):
        return {'source_id': self.source_id, 'medium_id': self.medium_id,
                'root': self.root, 'manifest_sha256': self.manifest_digest}


class SourceRegistry:
    """按卷维护活跃介质、接续代次与换源历史。"""

    def __init__(self, root):
        boot = load_medium(root)
        self._boot = boot
        self._order = list(boot.archive.shelves)
        self._active = {name: boot for name in self._order}
        self._generations = {name: 1 for name in self._order}
        self._pack_cache = {}
        self._history = deque(maxlen=32)
        self._lock = RLock()
        self._switch_lock = Lock()

    # ---- 读取路径：在查页时钉住本次读取使用的介质 -----------------------
    def source_for(self, name):
        with self._lock:
            medium = self._active.get(name)
        if medium is None:
            raise Problem(404, 'unknown_shelf', '卷未登记')
        return medium

    def pin(self, name):
        """一次性取得该卷当前介质与接续代次，避免两次加锁间发生换源。"""
        with self._lock:
            medium = self._active.get(name)
            if medium is None:
                raise Problem(404, 'unknown_shelf', '卷未登记')
            return medium, self._generations[name]

    def generation_of(self, name):
        with self._lock:
            return self._generations.get(name, 1)

    def page(self, name, number):
        return self.source_for(name).archive.page(name, number)

    def shelf(self, name):
        return self.source_for(name).archive.shelf(name)

    def list(self):
        with self._lock:
            return [{'name': name,
                     'pages': len(self._active[name].archive.shelves[name].pages),
                     'extent': self._active[name].archive.shelves[name].extent,
                     'source_id': self._active[name].source_id,
                     'generation': self._generations[name]}
                    for name in self._order]

    def pack_record(self, medium, name):
        key = (medium.source_id, name)
        cached = self._pack_cache.get(key)
        if cached is not None:
            return dict(cached)
        path = Path(medium.root) / f'{name}.pack'
        try:
            record = {'name': f'{name}.pack', 'bytes': path.stat().st_size,
                      'sha256': file_digest(path)}
        except OSError as exc:
            raise Problem(503, 'media_unavailable', '介质压缩片暂时不可读') from exc
        self._pack_cache[key] = record
        return dict(record)

    def shelf_view(self, name):
        medium, generation = self.pin(name)
        shelf = medium.archive.shelf(name)
        source = medium.public()
        source['generation'] = generation
        source['pack'] = self.pack_record(medium, name)
        return {'name': shelf.name, 'extent': shelf.extent,
                'pages': [page.public() for page in shelf.pages.values()],
                'source': source}

    def status(self):
        with self._lock:
            shelves = []
            for name in self._order:
                medium = self._active[name]
                pack = self._pack_cache.get((medium.source_id, name))
                shelves.append({'name': name, 'generation': self._generations[name],
                                **medium.public(),
                                'pack': dict(pack) if pack else None})
            return {'shelves': shelves, 'history': list(self._history)}

    # ---- 在线换源 ---------------------------------------------------------
    def switch(self, name, path, expected_generation=None):
        started = monotonic()
        # 换源操作串行化；耗时的全页核验在锁外进行，不阻塞常规读取查源。
        with self._switch_lock:
            with self._lock:
                if name not in self._active:
                    raise Problem(404, 'unknown_shelf', '卷未登记')
                current = self._active[name]
                current_generation = self._generations[name]
            if expected_generation is not None and expected_generation != current_generation:
                raise Problem(409, 'source_generation_conflict',
                               f'该卷来源代次已变为 {current_generation}，请重新核对后再换源',
                               details={'shelf': name, 'expected': expected_generation,
                                        'current': current_generation})

            candidate = load_medium(path)
            self._assert_same_lineage(name, current, candidate)
            verified = self._verify_shelf(name, candidate)
            pack = self.pack_record(candidate, name)
            verified_numbers = [item['page'] for item in verified]

            with self._lock:
                previous = self._active[name]
                previous_generation = self._generations[name]
                generation = previous_generation + 1
                source_view = {**candidate.public(), 'generation': generation, 'pack': pack,
                                'verified_pages': verified_numbers, 'verified': verified}
                self._active[name] = candidate
                self._generations[name] = generation
                self._pack_cache[(candidate.source_id, name)] = pack
                record = {
                    'shelf': name, 'outcome': 'switched',
                    'generation': generation,
                    'previous': {'generation': previous_generation, **previous.public()},
                    'source': source_view,
                    'verified_pages': verified_numbers,
                    'elapsed_ms': round((monotonic() - started) * 1000, 2),
                }
                self._history.append(record)
            return {'shelf': name, 'generation': generation,
                    'source': source_view,
                    'previous': {'generation': previous_generation, **previous.public()}}

    def _assert_same_lineage(self, name, current, candidate):
        current_shelf = current.archive.shelf(name)
        candidate_shelf = candidate.archive.shelf(name)
        differences = self._manifest_differences(current_shelf, candidate_shelf)
        if differences:
            raise Problem(409, 'source_identity_mismatch',
                           f'备用介质的 {name} 清单与当前卷不一致，拒绝接替',
                           details={'shelf': name, 'reason': 'manifest',
                                    'differences': differences[:12],
                                    'current_manifest_sha256': current.manifest_digest,
                                    'candidate_manifest_sha256': candidate.manifest_digest})
        # 字典按内容摘要归属：清单声明的每套字典都必须在候选介质中且字节一致。
        for number, page in candidate_shelf.pages.items():
            if page.dictionary is None:
                continue
            candidate_dict = candidate.archive.dictionaries.get(page.dictionary)
            current_dict = current.archive.dictionaries.get(page.dictionary)
            if candidate_dict is None or sha256(candidate_dict).hexdigest() != page.dictionary:
                raise Problem(409, 'source_identity_mismatch',
                              f'备用介质缺少 {name}/{number} 声明的字典归属，拒绝接替',
                              details={'shelf': name, 'reason': 'dictionary', 'page': number,
                                       'dictionary': page.dictionary})
            if current_dict is not None and current_dict != candidate_dict:
                raise Problem(409, 'source_identity_mismatch',
                              f'{name}/{number} 的字典内容与当前来源不相符，拒绝接替',
                              details={'shelf': name, 'reason': 'dictionary', 'page': number,
                                       'dictionary': page.dictionary})

    @staticmethod
    def _manifest_differences(current, candidate):
        differences = []
        if current.extent != candidate.extent:
            differences.append(f'extent: {current.extent} != {candidate.extent}')
        current_pages, candidate_pages = current.pages, candidate.pages
        for number in sorted(set(current_pages) | set(candidate_pages)):
            old = current_pages.get(number)
            new = candidate_pages.get(number)
            if old is None:
                differences.append(f'page {number}: 候选清单多出该页')
                continue
            if new is None:
                differences.append(f'page {number}: 候选清单缺少该页')
                continue
            for field in ('logical', 'size', 'offset', 'stored', 'encoding',
                          'dictionary', 'sha256'):
                if getattr(old, field) != getattr(new, field):
                    differences.append(f'page {number}.{field}: '
                                        f'{getattr(old, field)!r} != {getattr(new, field)!r}')
        return differences

    @staticmethod
    def _verify_shelf(name, medium):
        """按真实还原契约冷验目标卷每一页；任一片损坏即拒绝整份候选。"""
        verified = []
        for page in medium.archive.shelf(name).pages.values():
            try:
                packed = medium.archive.read(name, page)
                inflate(page, packed, medium.archive.dictionaries)
            except Problem as exc:
                if exc.code == 'media_unavailable':
                    raise
                raise Problem(422, 'source_page_unverified',
                              f'备用介质 {name}/{page.number} 的压缩片未通过核验，拒绝上线',
                              details={'shelf': name, 'page': page.number,
                                       'declared_sha256': page.sha256, 'cause': exc.code}) from exc
            verified.append({'page': page.number, 'size': page.size, 'sha256': page.sha256})
        return verified
