"""Tests for the review-only team alias candidate report."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from code.suggest_team_aliases import (  # noqa: E402
	filter_reviewed_candidates,
	find_candidates,
	load_team_events,
	normalize_team_name,
)


class TeamAliasCandidateTests(unittest.TestCase):
	def test_normalization_preserves_words_and_ignores_formatting(self):
		self.assertEqual(
			normalize_team_name("St. Joseph`s Collegiate"),
			normalize_team_name("St Josephs Collegiate"),
		)
		self.assertNotEqual(normalize_team_name("Valley Stream North"), normalize_team_name("Valley Stream South"))

	def test_candidate_reports_same_event_evidence(self):
		team_events = load_team_events([
			("Cobleskill-Richmondville", "event-1", 3),
			("Cobleskill Richmondville HS", "event-1", 2),
		])

		candidates = find_candidates(team_events)

		self.assertEqual(len(candidates), 1)
		self.assertEqual(candidates[0]["shared_events"], 1)
		appearance_counts = {
			candidates[0]["team_name_a"]: candidates[0]["matches_a"],
			candidates[0]["team_name_b"]: candidates[0]["matches_b"],
		}
		self.assertEqual(appearance_counts, {
			"Cobleskill-Richmondville": 3,
			"Cobleskill Richmondville HS": 2,
		})

	def test_similar_but_distinct_school_names_are_not_candidates(self):
		team_events = load_team_events([
			("Valley Stream North", "event-1", 1),
			("Valley Stream South", "event-1", 1),
		])

		self.assertEqual(find_candidates(team_events), [])

	def test_plural_suffix_and_spacing_variants_are_candidates(self):
		pairs = [("Wild Buffalos", "Wild Buffalo"), ("Ranger WC", "Ranger"), ("HerndonHawks", "Herndon Hawks"),
			("Pit Bull Academy", "Pit Bull")]
		for left, right in pairs:
			with self.subTest(left=left):
				candidates = find_candidates(load_team_events([(left, "e1", 1), (right, "e2", 1)]))
				self.assertEqual(len(candidates), 1)
				self.assertTrue(candidates[0]["exact_after_basic_normalization"])

	def test_reviewed_and_rejected_pairs_do_not_return_to_the_queue(self):
		candidates = find_candidates(load_team_events([
			("Valley Stream North Sr High", "event-1", 1),
			("Valley Stream South Sr High", "event-1", 1),
			("Cairo Durham", "event-2", 1),
			("Cairo-Durham", "event-3", 1),
		]))
		self.assertEqual(len(candidates), 2)
		self.assertEqual(filter_reviewed_candidates(candidates, "nysphsaa"), [])


if __name__ == "__main__":
	unittest.main()
