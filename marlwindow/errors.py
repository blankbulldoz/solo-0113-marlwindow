class Problem(Exception):
    def __init__(self, status, code, message, details=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.details = details


def damaged():
    return Problem(422, 'unverified_page', '压缩页无法通过清单核验')
