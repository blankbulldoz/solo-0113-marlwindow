from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / 'web'
ASSETS = {'/': ('index.html', 'text/html'), '/desk.css': ('desk.css', 'text/css'),
          '/desk.js': ('desk.js', 'text/javascript'), '/api.js': ('api.js', 'text/javascript'),
          '/dictionaries.js': ('dictionaries.js', 'text/javascript'),
          '/shelves.js': ('shelves.js', 'text/javascript'), '/profiles.js': ('profiles.js', 'text/javascript'),
          '/telemetry.js': ('telemetry.js', 'text/javascript')}


def asset(path):
    item = ASSETS.get(path)
    if item:
        filename, mime = item
        return (ROOT / filename).read_bytes(), f'{mime}; charset=utf-8'
