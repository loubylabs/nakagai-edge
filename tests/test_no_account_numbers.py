"""No account number in this repository. It is public, and so is every sdist.

A test needs an account of the right shape, never a real one. So anything
shaped like a brokerage account must be on the short list of fakes below.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAKES = {"000000001", "0AA00002"}
# A run of seven digits or more, or a digit, two letters and five digits.
ACCOUNT = re.compile(r"(?<![0-9A-Za-z])(?:\d{7,}|\d[A-Z]{2}\d{5})(?![0-9A-Za-z])", re.I)


def _unknown(text: str) -> list[str]:
    return [m.group() for m in ACCOUNT.finditer(text) if m.group() not in FAKES]


def test_every_account_shaped_value_is_a_known_fake():
    files = [ROOT / "README.md"]
    for folder in ("tests", "nakagai_edge"):
        files += [p for p in (ROOT / folder).rglob("*")
                  if p.is_file() and "__pycache__" not in p.parts]
    # The place, never the value: this message lands in a public CI log.
    found = [f"{p.relative_to(ROOT)}:{n}" for p in sorted(files)
             for n, line in enumerate(p.read_text().splitlines(), 1)
             if _unknown(line)]
    assert not found, f"use one of {sorted(FAKES)} instead, at {found}"


def test_the_check_sees_both_shapes():
    assert _unknown('"' + "12" * 4 + '"') and _unknown("x=" + "9" * 7)
    assert _unknown("'" + "7" + "xy" + "1" * 5 + "'")
    assert not _unknown("000000001 0AA00002 4_102_444_800.0 2026-08-05")
