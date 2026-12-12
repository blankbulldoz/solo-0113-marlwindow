from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / 'web'
ASSETS = {'/': ('index.html', 'text/html'), '/desk.css': ('desk.css', 'text/css'),
          '/desk.js': ('desk.js', 'text/javascript'), '/api.js': ('api.js', 'text/javascript'),
          '/shelves.js': ('shelves.js', 'text/javascript'), '/profiles.js': ('profiles.js', 'text/javascript'),
          '/sources.js': ('sources.js', 'text/javascript'),
          '/telemetry.js': ('telemetry.js', 'text/javascript')}


def asset(path):
    item = ASSETS.get(path)
    if item:
        filename, mime = item
        return (ROOT / filename).read_bytes(), f'{mime}; charset=utf-8'
