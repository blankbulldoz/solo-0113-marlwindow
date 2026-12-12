class Problem(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code


def damaged():
    return Problem(422, 'unverified_page', '压缩页无法通过清单核验')


def undelivered():
    return Problem(503, 'deadline_exceeded', '客户端期限已过，页面未交付')
