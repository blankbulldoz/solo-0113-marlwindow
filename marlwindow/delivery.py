from time import monotonic

from marlwindow.errors import undelivered
from marlwindow.response import respond
from marlwindow.service import millis


def send_page(handler, reading):
    headers = {'X-Read-Id': reading.request, 'X-Edition': reading.edition,
               'X-Page-SHA256': reading.sha256,
               'X-Residency': 'hit' if reading.cached else 'expanded', 'Accept-Ranges': 'bytes'}
    if reading.partial:
        end = reading.start + len(reading.body) - 1
        headers['Content-Range'] = f'bytes {reading.start}-{end}/{reading.size}'
    deadline = reading.deadline
    started = monotonic()
    outcome = 'send_aborted'
    try:
        if deadline is not None:
            remaining = deadline - monotonic()
            if remaining <= 0:
                outcome = 'deadline_exceeded'
                raise undelivered()
            handler.request.settimeout(min(4, remaining))
        respond(handler, 206 if reading.partial else 200, reading.body,
                'application/octet-stream', headers, deadline=deadline)
        outcome = 'sent'
    except TimeoutError:
        if deadline is not None and monotonic() >= deadline:
            outcome = 'deadline_exceeded'
        raise
    finally:
        if deadline is not None:
            try:
                handler.request.settimeout(4)
            except OSError:
                pass
        handler.server.service.readlog.append('send', request=reading.request, edition=reading.edition,
                                             outcome=outcome, elapsed_ms=millis(started),
                                             bytes=len(reading.body) if outcome == 'sent' else None)
