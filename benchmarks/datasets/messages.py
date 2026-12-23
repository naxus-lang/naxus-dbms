"""Synthetic English support notes. Two classes, same byte length and marker rate."""
from random import Random

MARKER = "escalated"
SIZE = 512
NOUNS = ("invoice order shipment payment delivery refund balance booking contract "
         "supplier retailer receipt enquiry warehouse courier transfer package "
         "customer account statement deposit quotation purchase subscription").split()
ACTIONS = ("checked verified reviewed recorded confirmed discussed inspected "
           "updated tracked located processed documented requested compared "
           "reconciled examined scheduled noted corrected scanned audited").split()
PLACES = ("Wellington Bristol Oslo Helsinki Lisbon Perth Glasgow Tokyo "
          "Melbourne Santiago Austin Boston Seattle Verona Lyon Adelaide "
          "Toronto Madrid Athens Dublin Ottawa Chicago Halifax Venice").split()


def prefix(key):
    rng = Random(key)
    pick = rng.choice
    lines = [f"Report {key:07d} was opened by the {pick(PLACES)} office."]
    for _ in range(7):
        lines.append(f"On day {rng.randint(1, 28)} the {pick(PLACES)} team {pick(ACTIONS)} "
                     f"the {pick(NOUNS)} for reference {rng.randint(100000, 999999)}.")
    return " ".join(lines)[:501].ljust(501)


FIXED = prefix(0)


def body(key, varied):
    status = MARKER if key % 20 == 3 else "completed"
    return (prefix(key) if varied else FIXED) + " " + status + "."


def record(key, varied):
    return key, int(key % 1000 == 0), key % 97, 12 if key == 42 else 0, body(key, varied)
