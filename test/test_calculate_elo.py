"""
Tests for Elo helper logic.

Run with: uv run python test/test_calculate_elo.py
"""

import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from code.calculate_elo import (  # noqa: E402
	apply_cooldown,
	is_fall,
	is_non_contest,
	k_components,
	provisional_k_mult,
	round_sort_key,
	season_of,
)


class RoundOrderTests(unittest.TestCase):
	def test_wrestler_path_order(self):
		path = [
			("Champ. Round 1", None),
			("Champ. Round 2", None),
			("Quarterfinal", None),
			("Semifinal", None),
			("Cons. Round 3", None),
			("Cons. Semi", None),
			("3rd Place Match", None),
			("1st Place Match", None),
		]
		keys = [round_sort_key(rd, lbl) for rd, lbl in path]
		self.assertEqual(keys, sorted(keys))
		self.assertEqual(len(set(keys)), len(keys))

	def test_label_fallback_and_round_of(self):
		self.assertEqual(round_sort_key(None, "Quarterfinal"), round_sort_key("Quarterfinal"))
		self.assertLess(round_sort_key("Round of 32"), round_sort_key("Round of 16"))
		self.assertLess(round_sort_key("Round of 16"), round_sort_key("Quarterfinal"))
		self.assertLess(round_sort_key("Cons. Round of 16"), round_sort_key("Cons. Quarterfinal"))
		self.assertLess(round_sort_key("Semis & 2nd WB (16 Man)"), round_sort_key("3rd WB"))


class DecisionTypeTests(unittest.TestCase):
	def test_tech_fall_is_not_a_fall(self):
		self.assertFalse(is_fall("Tech Fall", "TF-1.5"))
		self.assertTrue(is_fall("Fall", "Fall"))
		k_tf, type_mult, mov_mult, quick_mult, *_ = k_components("Tech Fall", "TF-1.5", 17, 2, None)
		self.assertEqual(quick_mult, 1.0)
		self.assertEqual(type_mult, 1.30)
		self.assertAlmostEqual(k_tf, 48.0 * 1.30 * 1.60)

	def test_non_contests(self):
		for dt, dc in [("Forfeit", "For."), ("Injury Default", "Inj."), ("Medical Forfeit", "M. For."), ("Disqualification", "DQ"), (None, "NC")]:
			self.assertTrue(is_non_contest(dt, dc), (dt, dc))
		self.assertFalse(is_non_contest("Decision", "Dec"))
		self.assertFalse(is_non_contest("Fall", "Fall"))


class RatingAdjustmentTests(unittest.TestCase):
	def test_cooldown_has_no_floor(self):
		cooled = apply_cooldown(600.0, date(2020, 1, 1), date(2021, 1, 1))
		self.assertGreater(cooled, 600.0)
		self.assertLess(cooled, 800.0)

	def test_season_boundary_is_sept_1(self):
		self.assertEqual(season_of(date(2024, 8, 31)), 2023)
		self.assertEqual(season_of(date(2024, 9, 1)), 2024)

	def test_provisional_k_tapers(self):
		self.assertEqual(provisional_k_mult(0), 2.0)
		self.assertAlmostEqual(provisional_k_mult(5), 1.5)
		self.assertEqual(provisional_k_mult(10), 1.0)
		self.assertEqual(provisional_k_mult(50), 1.0)


if __name__ == "__main__":
	unittest.main()
