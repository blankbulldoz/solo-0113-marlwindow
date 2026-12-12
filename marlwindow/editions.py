from collections import OrderedDict

from marlwindow.errors import Problem


class EditionChain:
    """一条乐观并发的策略代次链，服务于一个策略作用域。

    全局作用域在进程启动时以默认策略作为代次 1，保持既有发布/复原语义。
    卷作用域（shelf）在首次局部发布前是空链：该卷的有效档位继承全局当前档；
    首次局部发布以观察到的全局代次作为入场期望，落为该卷自己的代次 1。
    此后该卷的 ``expected`` 只与本卷链的当前代次比对，因此一次全局发布
    不会让该卷的旧观察变成冲突，局部复原也不会回写全局链或其他卷。

    所有变更都在 Gate 的条件锁内调用；激活与入场共享同一把锁。
    """

    def __init__(self, settings=None):
        if settings is None:
            self.current = 0
            self.history = OrderedDict()
        else:
            self.current = 1
            self.history = OrderedDict({1: settings})

    def active(self):
        if self.current == 0:
            raise KeyError('空的卷代次链尚无局部档位')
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
        edition, profile = self.active()
        return {'edition': edition, 'profile': profile.public(),
                'history': [{'edition': key, 'profile': value.public()}
                            for key, value in self.history.items()]}


# 旧名称保留为全局链的别名，便于外部按模块导入。
Editions = EditionChain
