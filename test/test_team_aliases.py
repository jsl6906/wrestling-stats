"""Tests for reviewed team aliases and their ingestion paths."""

import csv
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent.parent))

from code import parse_round_html  # noqa: E402
from code.scrape_usaw_results import parse_placement_name  # noqa: E402
from code.team_aliases import load_team_aliases, resolve_team_alias  # noqa: E402


class TeamAliasTests(unittest.TestCase):
    def test_approved_squad_maps_to_parent_only_in_its_governing_body(self):
        self.assertEqual(
            resolve_team_alias("Freedom (South Riding) B", "vhsl"),
            "Freedom (South Riding)",
        )
        self.assertIsNone(resolve_team_alias("Freedom (South Riding) B", "nysphsaa"))

    def test_parser_uses_approved_names_and_preserves_legacy_cleanup_for_unknowns(self):
        with patch.object(parse_round_html, "GOV_BODY", "vhsl"):
            canonical = parse_round_html._normalize_team_name("Freedom (South Riding) B")
            self.assertEqual(canonical, "Freedom (South Riding)")
            self.assertEqual(parse_round_html._normalize_team_name(canonical), canonical)
            self.assertEqual(parse_round_html._normalize_team_name("Unreviewed Club HS"), "Unreviewed Club")
            self.assertIsNone(parse_round_html._normalize_team_name(None))

    def test_usaw_placements_use_the_same_aliases(self):
        with patch.object(parse_round_html, "GOV_BODY", "va_usa"):
            self.assertEqual(
                parse_placement_name("Alex Doe (NORTH CAROLINA WRESTLING FACTORY - RED)"),
                ("Alex Doe", "NORTH CAROLINA WRESTLING FACTORY"),
            )

    def test_invalid_decisions_fail_instead_of_silently_merging(self):
        cases = [
            ([("A", "B", "approve"), ("a", "C", "approve")], "conflicting"),
            ([("A", "B", "approve"), ("B", "C", "approve")], "chained or cyclic"),
            ([("A", "B", "approve"), ("A", "B", "reject")], "rejected pair"),
        ]
        with tempfile.TemporaryDirectory() as directory:
            for index, (decisions, error) in enumerate(cases):
                with self.subTest(error=error):
                    path = Path(directory) / f"decisions_{index}.csv"
                    with path.open("w", newline="", encoding="utf-8") as source:
                        writer = csv.writer(source)
                        writer.writerow(["gov_body", "observed_team", "canonical_team", "decision", "notes"])
                        for observed, canonical, decision in decisions:
                            writer.writerow(["vhsl", observed, canonical, decision, "Test"])
                    with self.assertRaisesRegex(ValueError, error):
                        load_team_aliases(path)

    def test_rejected_schools_remain_separate(self):
        left = resolve_team_alias("Valley Stream North Sr High", "nysphsaa")
        right = resolve_team_alias("Valley Stream South Sr High", "nysphsaa")
        self.assertIsNone(left)
        self.assertIsNone(right)


if __name__ == "__main__":
    unittest.main()
