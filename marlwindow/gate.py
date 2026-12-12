from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Condition
from time import monotonic

from marlwindow.editions import EditionChain
from marlwindow.errors import Problem


@dataclass(frozen=True)
class Admission:
    """一次读取入场时取得的不可变策略快照。

    ``scope`` 为 ``global`` 时使用全局链；为 ``shelf`` 时使用该卷自己的
    局部链。``shelf`` 始终是请求的卷名，便于事件与响应头核对。
    """

    edition: int
    profile: object
    scope: str
    shelf: str | None


class Gate:
    def __init__(self, settings, resident, shelf_names=()):
        self._cv = Condition()
        self._global = EditionChain(settings)
        self._shelves = {name: EditionChain() for name in shelf_names}
        self._resident = resident
        self._waiting = deque()
        self._active = 0

    def _chain(self, shelf):
        if shelf is None:
            return self._global
        chain = self._shelves.get(shelf)
        if chain is None:
            raise Problem(404, 'unknown_shelf', '卷未登记')
        return chain

    def _resolve(self, shelf):
        """解析某卷读取实际使用的代次与完整档位。

        卷已有局部链时用局部链当前档；否则动态继承全局当前档，所以全局
        发布对所有未局部换档的卷立即生效。
        """
        chain = self._shelves.get(shelf) if shelf is not None else None
        if chain is not None and chain.current:
            edition, profile = chain.active()
            return edition, profile, 'shelf', shelf
        edition, profile = self._global.active()
        return edition, profile, 'global', shelf

    def _enter(self, shelf):
        with self._cv:
            admission = self._admission_snapshot(shelf)
            if not self._waiting and self._active < admission.profile.workers:
                self._active += 1
                return admission
            if len(self._waiting) >= admission.profile.queue or admission.profile.wait_ms == 0:
                raise Problem(503, 'queue_full', '没有可用的还原名额')
            marker = object()
            self._waiting.append(marker)
            expires = monotonic() + admission.profile.wait_ms / 1000
            try:
                while True:
                    remaining = expires - monotonic()
                    if remaining <= 0:
                        raise Problem(503, 'queue_expired', '等待还原名额超时')
                    admission = self._admission_snapshot(shelf)
                    if self._waiting[0] is marker and self._active < admission.profile.workers:
                        self._active += 1
                        return admission
                    self._cv.wait(remaining)
            finally:
                self._waiting.remove(marker)
                self._cv.notify_all()

    def _admission_snapshot(self, shelf):
        edition, profile, scope, scope_shelf = self._resolve(shelf)
        return Admission(edition, profile, scope, scope_shelf)

    @contextmanager
    def admit(self, shelf=None):
        admission = self._enter(shelf)
        try:
            yield admission
        finally:
            with self._cv:
                self._active -= 1
                self._cv.notify_all()

    def change(self, expected, *, shelf=None, settings=None, target=None):
        with self._cv:
            if shelf is None:
                if settings is None:
                    edition, effective = self._global.restore(expected, target)
                else:
                    edition, effective = self._global.publish(expected, settings)
                self._resident.resize(effective.resident_bytes)
                result = self._state()
                result['scope'] = 'global'
                self._cv.notify_all()
                return result

            chain = self._chain(shelf)
            if chain.current == 0:
                # 该卷尚无局部代次，一直继承全局档。首次局部变更的期望观察
                # 必须是当前全局代次；局部发布直接落为卷代次 1，局部复原
                # 则允许从全局历史中取一档作为该卷的首个局部档。
                if type(expected) is not int or expected != self._global.current:
                    raise Problem(409, 'edition_conflict',
                                  '该卷继承的全局档位已改变，请重新读取该卷当前档位')
                if settings is not None:
                    first = settings
                else:
                    if type(target) is not int or target not in self._global.history:
                        raise Problem(404, 'unknown_edition', '该历史代次已不可复原')
                    first = self._global.history[target]
                chain.history[1] = first
                chain.current = 1
                edition, effective = 1, first
            elif settings is None:
                edition, effective = chain.restore(expected, target)
            else:
                edition, effective = chain.publish(expected, settings)
            self._resident.resize(effective.resident_bytes)
            self._cv.notify_all()
            return self._scope_state(shelf, edition, effective)

    def _scope_state(self, shelf, edition, profile):
        chain = self._shelves[shelf]
        return {'scope': 'shelf', 'shelf': shelf, 'edition': edition,
                'profile': profile.public(),
                'history': [{'edition': key, 'profile': value.public()}
                            for key, value in chain.history.items()],
                'active': self._active, 'waiting': len(self._waiting)}

    def scope_status(self, shelf):
        with self._cv:
            return self._shelf_state(shelf)

    def _shelf_state(self, shelf):
        chain = self._chain(shelf)
        if chain.current:
            return {'scope': 'shelf', 'shelf': shelf, **chain.status()}
        global_status = self._global.status()
        return {'scope': 'global', 'shelf': shelf, 'edition': global_status['edition'],
                'profile': global_status['profile'], 'history': global_status['history']}

    def _shelves_state(self):
        return {name: self._shelf_state(name) for name in self._shelves}

    def _state(self):
        return {**self._global.status(), 'active': self._active,
                'waiting': len(self._waiting), 'shelves': self._shelves_state()}

    def status(self):
        with self._cv:
            return self._state()
