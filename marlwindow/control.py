from marlwindow.errors import Problem
from marlwindow.settings import Settings


def _shelf_from(body, path_shelf):
    body_shelf = body.get('shelf')
    if path_shelf is not None and body_shelf is not None and body_shelf != path_shelf:
        raise Problem(400, 'invalid_change', '路径中的卷与正文中的卷不一致')
    shelf = path_shelf if path_shelf is not None else body_shelf
    if shelf is not None and (type(shelf) is not str or not shelf):
        raise Problem(400, 'invalid_change', '卷名必须是非空字符串')
    return shelf


def change(service, action, body, path_shelf=None):
    shelf = _shelf_from(body, path_shelf)
    if action == 'publish':
        if set(body) != {'expected', 'profile'} and set(body) != {'expected', 'profile', 'shelf'}:
            raise Problem(400, 'invalid_change', '变更条件或正文无效')
        result = service.gate.change(body['expected'], shelf=shelf,
                                     settings=Settings.parse(body['profile']))
    elif action == 'restore':
        if set(body) != {'expected', 'target'} and set(body) != {'expected', 'target', 'shelf'}:
            raise Problem(400, 'invalid_change', '变更条件或正文无效')
        result = service.gate.change(body['expected'], shelf=shelf, target=body['target'])
    else:
        raise Problem(400, 'invalid_change', '变更条件或正文无效')
    service.readlog.append('activation', edition=result['edition'], outcome=action,
                           scope=result.get('scope', 'global'), shelf=result.get('shelf'))
    return result
