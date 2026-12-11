from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Page:
    number: int
    logical: int
    size: int
    offset: int
    stored: int
    encoding: str
    dictionary: str | None
    sha256: str

    def public(self):
        result = asdict(self)
        del result['offset']
        return result


@dataclass(frozen=True)
class Shelf:
    name: str
    extent: int
    pages: dict[int, Page]
