"""Generate review-only team-name alias candidates for the configured governing body.

Candidates are evidence for manual review, not instructions to merge teams.
"""

from __future__ import annotations

import argparse
import csv
from difflib import SequenceMatcher
from pathlib import Path
from typing import Iterable, Mapping, TypedDict

try:
	from .config import GOV_BODY
	from .db import get_pg_connection
	from .team_aliases import DECISIONS_PATH, load_team_aliases, normalize_team_key as normalize_team_name
except ImportError:
	from config import GOV_BODY
	from db import get_pg_connection
	from team_aliases import DECISIONS_PATH, load_team_aliases, normalize_team_key as normalize_team_name


MIN_SIMILARITY = 0.88
MIN_TOKEN_OVERLAP = 0.8
# Organization-type words that rarely distinguish one club from another.
FILLER_TOKENS = frozenset({
	"academy", "association", "athletic", "athletics", "club", "inc", "team", "wc", "wrestling", "youth",
})


def comparison_key(name: str) -> str:
	"""Looser key for candidate discovery: drops filler words and simple plurals."""
	tokens = normalize_team_name(name).split()
	core = [token for token in tokens if token not in FILLER_TOKENS] or tokens
	return " ".join(
		token[:-1] if len(token) > 3 and token.endswith("s") and not token.endswith("ss") else token
		for token in core
	)


class TeamAliasCandidate(TypedDict):
	team_name_a: str
	team_name_b: str
	similarity: float
	exact_after_basic_normalization: bool
	shared_events: int
	matches_a: int
	matches_b: int


def find_candidates(
	team_events: Mapping[str, Mapping[str, int]],
) -> list[TeamAliasCandidate]:
	"""Find close team-name pairs and include event overlap as review evidence."""
	names = sorted(name for name in team_events if normalize_team_name(name))
	normalized = {name: comparison_key(name) for name in names}
	candidates: list[TeamAliasCandidate] = []

	for index, left in enumerate(names):
		left_tokens = set(normalized[left].split())
		for right in names[index + 1:]:
			right_tokens = set(normalized[right].split())
			token_overlap = len(left_tokens & right_tokens) / min(len(left_tokens), len(right_tokens))
			similarity = SequenceMatcher(
				None, normalized[left], normalized[right], autojunk=False
			).ratio()
			exact_normalized = normalized[left].replace(" ", "") == normalized[right].replace(" ", "")
			if not exact_normalized and (
				similarity < MIN_SIMILARITY or token_overlap < MIN_TOKEN_OVERLAP
			):
				continue

			shared_events = set(team_events[left]) & set(team_events[right])
			candidates.append({
				"team_name_a": left,
				"team_name_b": right,
				"similarity": round(similarity, 4),
				"exact_after_basic_normalization": exact_normalized,
				"shared_events": len(shared_events),
				"matches_a": sum(team_events[left].values()),
				"matches_b": sum(team_events[right].values()),
			})

	return sorted(
		candidates,
		key=lambda row: (
			row["shared_events"] > 0,
			-row["similarity"],
			row["team_name_a"],
			row["team_name_b"],
		),
	)


def filter_reviewed_candidates(
	candidates: list[TeamAliasCandidate], gov_body: str
) -> list[TeamAliasCandidate]:
	mapping = load_team_aliases().get(gov_body, {})
	with DECISIONS_PATH.open(newline="", encoding="utf-8-sig") as source:
		rejected = {
			frozenset(
				normalize_team_name(mapping.get(normalize_team_name(row[field]), row[field]))
				for field in ("observed_team", "canonical_team")
			)
			for row in csv.DictReader(source)
			if row["gov_body"] == gov_body and row["decision"] == "reject"
		}
	pending: list[TeamAliasCandidate] = []
	for candidate in candidates:
		left = normalize_team_name(candidate["team_name_a"])
		right = normalize_team_name(candidate["team_name_b"])
		if left in mapping and right in mapping and mapping[left] == mapping[right]:
			continue
		pair = frozenset(normalize_team_name(mapping.get(key, key)) for key in (left, right))
		if pair not in rejected:
			pending.append(candidate)
	return pending


def load_team_events(rows: Iterable[tuple[str, str, int]]) -> dict[str, dict[str, int]]:
	"""Build a team-to-event map from (team, event_id, match_count) query rows."""
	team_events: dict[str, dict[str, int]] = {}
	for team, event_id, match_count in rows:
		team_events.setdefault(team, {})[event_id] = match_count
	return team_events


def main() -> None:
	parser = argparse.ArgumentParser(
		description="Write review-only team-name alias candidates; no names are merged."
	)
	parser.add_argument(
		"--output",
		type=Path,
		default=Path(f"team_alias_candidates_{GOV_BODY}.csv"),
		help="CSV output path (default: team_alias_candidates_<gov_body>.csv)",
	)
	args = parser.parse_args()

	with get_pg_connection() as conn:
		rows = conn.execute(
			"""--sql
			SELECT team, event_id, COUNT(*) AS match_count
			FROM (
				SELECT winner_team AS team, event_id
				FROM matches
				WHERE gov_body = %s AND winner_team IS NOT NULL AND BTRIM(winner_team) <> ''
				UNION ALL
				SELECT loser_team AS team, event_id
				FROM matches
				WHERE gov_body = %s AND loser_team IS NOT NULL AND BTRIM(loser_team) <> ''
			) AS appearances
			WHERE event_id IS NOT NULL
			GROUP BY team, event_id
			ORDER BY team, event_id
			""",
			[GOV_BODY, GOV_BODY],
		).fetchall()

	candidates = filter_reviewed_candidates(find_candidates(load_team_events(rows)), GOV_BODY)
	args.output.parent.mkdir(parents=True, exist_ok=True)
	with args.output.open("w", newline="", encoding="utf-8-sig") as output_file:
		fields = [
			"team_name_a",
			"team_name_b",
			"similarity",
			"exact_after_basic_normalization",
			"shared_events",
			"matches_a",
			"matches_b",
		]
		writer = csv.DictWriter(output_file, fieldnames=fields)
		writer.writeheader()
		writer.writerows(candidates)

	print(f"Wrote {len(candidates)} review-only candidates to {args.output}")


if __name__ == "__main__":
	main()
