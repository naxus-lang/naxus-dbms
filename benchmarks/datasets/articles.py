"""The logical dataset and its reference values are independent of all drivers."""
import re

NAME = "articles-v1"
N = 100_000
SIZES = (N, 1_000_000, 10_000_000)
BODY = "a" + "b" * 511
REVISION = 12


def totals(rows):
    cycles, remainder = divmod(rows, 97)
    total = cycles * sum(range(97)) + sum(range(1, remainder + 1))
    return total, sum(i % 97 for i in range(1000, rows + 1, 1000))


TOTAL, PUBLISHED = totals(N)


def table_name(value):
    if not re.fullmatch(r"art_[0-9a-f]{10}", value):
        raise ValueError("Invalid article table name")
    return value


def check(got, want):
    if got != want:
        raise ValueError(f"Expected {want!r}, got {got!r}")


def check_articles(records):
    count = 0
    for count, row in enumerate(records, start=1):
        check(row, (count, int(count % 1000 == 0), count % 97,
                    REVISION if count == 42 else 0, BODY))
    check(count, N)
    return count


def grouped(rows=N):
    published = [0] * 97
    for i in range(1000, rows + 1, 1000):
        published[i % 97] += 1
    groups = []
    for score in range(97):
        ids = range(score or 97, rows + 1, 97)
        if ids:
            groups.append((score, len(ids), published[score], (ids[0] + ids[-1]) * len(ids) // 2))
    return groups
