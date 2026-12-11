"""Resolve reviewed, governing-body-scoped team aliases without fuzzy matching."""

from __future__ import annotations

import csv
import re
import unicodedata
from functools import lru_cache
from pathlib import Path
from typing import Optional


DECISIONS_PATH = Path(__file__).parent.parent / "data" / "team_alias_decisions.csv"


def normalize_team_key(name: str) -> str:
    value = unicodedata.normalize("NFKD", name).casefold()
    value = "".join(char for char in value if not unicodedata.combining(char))
    value = value.translate(str.maketrans("", "", "'`\u2018\u2019\u02bc"))
    return " ".join(re.findall(r"[^\W_]+", value))


@lru_cache(maxsize=8)
def load_team_aliases(path: Path = DECISIONS_PATH) -> dict[str, dict[str, str]]:
    aliases: dict[str, dict[str, str]] = {}
    rejected: list[tuple[str, str, str, int]] = []
    with path.open(newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        required = {"gov_body", "observed_team", "canonical_team", "decision", "notes"}
        if reader.fieldnames is None or set(reader.fieldnames) != required:
            raise ValueError(f"{path}: expected columns {sorted(required)}")
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"{path}:{reader.line_num}: malformed CSV row")
            body = row["gov_body"]
            observed = normalize_team_key(row["observed_team"])
            canonical = row["canonical_team"]
            target = normalize_team_key(canonical)
            if not body or body != body.strip().lower() or not observed or not target:
                raise ValueError(f"{path}:{reader.line_num}: invalid governing body or team name")
            if canonical != canonical.strip():
                raise ValueError(f"{path}:{reader.line_num}: canonical names must not have surrounding whitespace")
            if row["decision"] == "reject":
                rejected.append((body, observed, target, reader.line_num))
                continue
            if row["decision"] != "approve":
                raise ValueError(f"{path}:{reader.line_num}: decision must be approve or reject")
            mapping = aliases.setdefault(body, {})
            if observed in mapping and mapping[observed] != canonical:
                raise ValueError(f"{path}:{reader.line_num}: conflicting aliases for {row['observed_team']!r}")
            mapping[observed] = canonical

    for body, mapping in aliases.items():
        for observed, canonical in mapping.items():
            target = normalize_team_key(canonical)
            if target in mapping and mapping[target] != canonical:
                raise ValueError(f"{path}: chained or cyclic alias in {body}: {observed!r} -> {canonical!r}")
        # A canonical label must bypass legacy cleanup, even when it has no explicit self-row.
        for canonical in list(mapping.values()):
            mapping[normalize_team_key(canonical)] = canonical
    for body, left, right, line in rejected:
        mapping = aliases.get(body, {})
        left_target = normalize_team_key(mapping.get(left, left))
        right_target = normalize_team_key(mapping.get(right, right))
        if left_target == right_target:
            raise ValueError(f"{path}:{line}: approved aliases would merge a rejected pair")
    return aliases


def resolve_team_alias(team: Optional[str], gov_body: str) -> Optional[str]:
    if team is None:
        return None
    return load_team_aliases().get(gov_body, {}).get(normalize_team_key(team))
