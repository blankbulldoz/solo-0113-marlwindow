from time import monotonic


def millis(start):
    return round((monotonic() - start) * 1000, 2)
