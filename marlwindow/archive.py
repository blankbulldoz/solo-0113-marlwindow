from pathlib import Path

from marlwindow.dictionaries import load_dictionaries
from marlwindow.errors import Problem, damaged
from marlwindow.index import load_shelves


class Archive:
    def __init__(self, root):
        self.root = Path(root)
        self.dictionaries = load_dictionaries(self.root)
        self.shelves = load_shelves(self.root, self.dictionaries)

    def shelf(self, name):
        if name not in self.shelves:
            raise Problem(404, 'unknown_shelf', '卷未登记')
        return self.shelves[name]

    def page(self, name, number):
        page = self.shelf(name).pages.get(number)
        if page is None:
            raise Problem(404, 'absent_page', '清单没有该页')
        return page

    def list(self):
        return [{'name': item.name, 'pages': len(item.pages), 'extent': item.extent}
                for item in self.shelves.values()]

    def read(self, name, page):
        try:
            with (self.root / f'{name}.pack').open('rb') as fd:
                fd.seek(page.offset)
                data = fd.read(page.stored)
        except OSError as exc:
            raise Problem(503, 'media_unavailable', '压缩介质暂时不可读') from exc
        if len(data) != page.stored:
            raise damaged()
        return data
