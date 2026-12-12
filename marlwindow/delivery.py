from time import monotonic

from marlwindow.response import respond
from marlwindow.service import millis


def send_page(handler, reading):
    headers = {'X-Read-Id': reading.request, 'X-Edition': reading.edition,
               'X-Page-SHA256': reading.sha256,
               'X-Source-Id': reading.source_id,
               'X-Source-Generation': str(reading.source_generation),
               'X-Residency': 'hit' if reading.cached else 'expanded', 'Accept-Ranges': 'bytes'}
    if reading.partial:
        end = reading.start + len(reading.body) - 1
        headers['Content-Range'] = f'bytes {reading.start}-{end}/{reading.size}'
    started = monotonic()
    outcome = 'send_aborted'
    try:
        respond(handler, 206 if reading.partial else 200, reading.body,
                'application/octet-stream', headers)
        outcome = 'sent'
    finally:
        handler.server.service.readlog.append('send', request=reading.request, edition=reading.edition,
                                             outcome=outcome, elapsed_ms=millis(started),
                                             bytes=len(reading.body) if outcome == 'sent' else None)
