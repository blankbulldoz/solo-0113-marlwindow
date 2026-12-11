import json
import re

from marlwindow.model import Page, Shelf

MAX_PAGE = 2 * 1024 * 1024
DIGEST = re.compile(r'[a-f0-9]{64}')
NAME = re.compile(r'[a-z][a-z0-9-]{0,31}')


def check_extent(page, previous, packed, dictionaries):
    numbers = (page.number, page.logical, page.size, page.offset, page.stored)
    if any(type(value) is not int for value in numbers):
        raise ValueError('页位置必须是整数')
    if (page.number < 0 or page.logical < previous or not 1 <= page.size <= MAX_PAGE
            or page.offset < 0 or not 1 <= page.stored <= MAX_PAGE + 65536
            or page.offset + page.stored > packed or DIGEST.fullmatch(page.sha256) is None):
        raise ValueError('清单页界线无效')
    if page.encoding == 'plain' and page.dictionary is None and page.size == page.stored:
        return
    if page.encoding == 'deflate' and (page.dictionary is None or page.dictionary in dictionaries):
        return
    raise ValueError('页编码和字典声明不一致')


def load_shelves(root, dictionaries):
    manifest = json.loads((root / 'shelves.json').read_text())
    if manifest['format'] != 1 or not manifest['shelves']:
        raise ValueError('清单版本无效或卷为空')
    shelves = {}
    for name, item in manifest['shelves'].items():
        if not NAME.fullmatch(name):
            raise ValueError('卷名无效')
        packed = (root / f'{name}.pack').stat().st_size
        pages = {}
        end = 0
        ranges = []
        for entry in item['pages']:
            page = Page(**entry)
            check_extent(page, end, packed, dictionaries)
            if page.number in pages:
                raise ValueError('页号重复')
            pages[page.number] = page
            end = page.logical + page.size
            ranges.append((page.offset, page.offset + page.stored))
        if not pages or type(item['extent']) is not int or item['extent'] < end:
            raise ValueError('卷地址范围无效')
        ranges.sort()
        if any(current[0] < prior[1] for prior, current in zip(ranges, ranges[1:])):
            raise ValueError('压缩片重叠')
        shelves[name] = Shelf(name, item['extent'], pages)
    return shelves
