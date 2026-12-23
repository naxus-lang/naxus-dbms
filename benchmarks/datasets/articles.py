"""The logical dataset and its reference values are independent of all drivers."""
import re

NAME = "articles-v1"
N = 100_000
BODY = "a" + "b" * 511
REVISION = 12
TOTAL = sum(i % 97 for i in range(1, N + 1))
PUBLISHED = sum(i % 97 for i in range(1000, N + 1, 1000))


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


def grouped():
    groups = [[0, 0, 0] for _ in range(97)]
    for i in range(1, N + 1):
        group = groups[i % 97]
        group[0] += 1
        group[1] += int(i % 1000 == 0)
        group[2] += i
    return [(score, *values) for score, values in enumerate(groups)]
