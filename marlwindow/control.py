from marlwindow.errors import Problem
from marlwindow.settings import Settings


def change(service, action, body):
    if action == 'publish' and body.keys() == {'expected', 'profile'}:
        result = service.gate.change(body['expected'], settings=Settings.parse(body['profile']))
    elif action == 'restore' and body.keys() == {'expected', 'target'}:
        result = service.gate.change(body['expected'], target=body['target'])
    else:
        raise Problem(400, 'invalid_change', '变更条件或正文无效')
    service.readlog.append('activation', edition=result['edition'], outcome=action)
    return result


def change_dictionary(service, action, body):
    if body.keys() != {'digest'}:
        raise Problem(400, 'invalid_digest', '需提交字典摘要 digest')
    return service.change_dictionary(action, body['digest'])
