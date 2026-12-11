from collections import OrderedDict

from marlwindow.errors import Problem


class Editions:
    """Call under the gate condition; activation and admission share that lock."""

    def __init__(self, settings):
        self.current = 1
        self.history = OrderedDict({1: settings})

    def active(self):
        return self.current, self.history[self.current]

    def publish(self, expected, settings):
        if type(expected) is not int or expected != self.current:
            raise Problem(409, 'edition_conflict', '生效代次已改变，请重新读取')
        self.current += 1
        self.history[self.current] = settings
        if len(self.history) > 24:
            self.history.popitem(last=False)
        return self.active()

    def restore(self, expected, target):
        if type(target) is not int or target not in self.history:
            raise Problem(404, 'unknown_edition', '该历史代次已不可复原')
        return self.publish(expected, self.history[target])

    def status(self):
        return {'edition': self.current, 'profile': self.history[self.current].public(),
                'history': [{'edition': k, 'profile': v.public()} for k, v in self.history.items()]}
