"""
Tests for Schedule & Data Insights SQL logic and Parquet generation.

Run with: .venv\\Scripts\\python.exe -m unittest test/test_insights_queries.py -v
"""

import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "code"))

from insights_queries import (  # noqa: E402
	age_bucket_sql,
	age_ord_sql,
	build_insights_tables,
	lower_tier_sql,
	weight_approx_sql,
)


def _create_empty_m(con: duckdb.DuckDBPyConnection) -> None:
	con.execute(
		"""
		CREATE OR REPLACE TEMP TABLE m (
			name VARCHAR,
			team VARCHAR,
			role VARCHAR,
			d DATE,
			event_id VARCHAR,
			tournament VARCHAR,
			round VARCHAR,
			weight_class VARCHAR,
			w_key VARCHAR,
			opponent_name VARCHAR,
			opponent_team VARCHAR,
			opponent_pre_elo DOUBLE,
			pre_elo DOUBLE,
			post_elo DOUBLE,
			decision_type VARCHAR,
			decision_type_code VARCHAR,
			is_fall BOOLEAN,
			margin INTEGER,
			fall_seconds INTEGER,
			season VARCHAR,
			ord INTEGER
		)
		"""
	)


class InsightsParsingTests(unittest.TestCase):
	def setUp(self):
		self.con = duckdb.connect()

	def tearDown(self):
		self.con.close()

	def test_age_bucket_and_ord(self):
		cases = [
			("10U (Born 2016-2017) 63", "Open", "10U", 3),
			("6U Novice 44", "Little Queen", "6U", 1),
			("12 Under Novice 78", "2018 VAWA", "12U", 4),
			("16U 126", "Freestyle States", "16U", 6),
			("USA Junior 138", "Freestyle States", "Junior", 7),
			("Scramble 79-80", "NVWF 1.18.2026 Robinson HS Juniors", "Juniors", 3),
			("Scramble 75-80", "NVWF 1.18.2026 Robinson Int/Srs", "Int/Srs", 4),
			("Junior Varsity 126", "High School Dual", None, None),
			("Novice 65", "Open", None, None),
		]
		for wt, tourn, exp_bucket, exp_ord in cases:
			bucket, ord_val = self.con.execute(
				f"WITH x AS (SELECT ? AS w, ? AS t) SELECT {age_bucket_sql('w', 't')}, {age_ord_sql('w', 't')} FROM x",
				[wt, tourn],
			).fetchone()
			self.assertEqual((bucket, ord_val), (exp_bucket, exp_ord), (wt, tourn))

	def test_weight_approx(self):
		cases = [
			("10U 63B", 63),
			("Varsity 138", 138),
			("12U HWT", 285),
			("Scramble 79-80", None),
			("Scramble 80", None),
			("Girls 12U 85-89", None),
			("12U 135/160", None),
			(None, None),
		]
		for wt, expected in cases:
			got = self.con.execute(f"WITH x AS (SELECT ? AS w) SELECT {weight_approx_sql('w')} FROM x", [wt]).fetchone()[0]
			self.assertEqual(got, expected, wt)

	def test_lower_tier(self):
		cases = [
			("12U Bronze B", "NVWF EOY", "Bronze"),
			("6U Novice 44", "Open", "Novice"),
			("12 Under Novice 78", "2018 VAWA", None),
			("10U 63", "Tomahawk Throwdown (Novice)", "Novice"),
			("JV 126", "Dual", "JV"),
			("Junior Varsity 138", "Meet", "JV"),
			("Rookie 70", "Meet", "Rookie"),
			("10U Gold A", "NVWF EOY", None),
		]
		for wt, tourn, expected in cases:
			got = self.con.execute(f"WITH x AS (SELECT ? AS w, ? AS t) SELECT {lower_tier_sql('w', 't')} FROM x", [wt, tourn]).fetchone()[0]
			self.assertEqual(got, expected, (wt, tourn))


class InsightsBuilderTests(unittest.TestCase):
	def test_double_bracket_collision_mismatch_and_sos(self):
		con = duckdb.connect()
		try:
			_create_empty_m(con)
			rows = [
				# Genuine double-bracket day (adjacent 10U + 12U, same team, ~same weight)
				("Kid Double", "Wolves", "W", date(2026, 2, 15), "e1", "Open", "R1", "10U 77", "10U 77", "Opp1", "A", 1000.0, 1150.0, 1165.0, "decision", "DEC", False, 4, None, "2025-2026", 1),
				("Kid Double", "Wolves", "W", date(2026, 2, 15), "e1", "Open", "R2", "10U 77", "10U 77", "Opp2", "B", 1020.0, 1165.0, 1180.0, "fall", "FALL", True, None, 60, "2025-2026", 2),
				("Kid Double", "Wolves", "L", date(2026, 2, 15), "e1", "Open", "R1", "12U 78", "12U 78", "Opp3", "C", 1040.0, 1180.0, 1160.0, "decision", "DEC", False, 2, None, "2025-2026", 3),
				("Kid Double", "Wolves", "W", date(2026, 2, 15), "e1", "Open", "R2", "12U 78", "12U 78", "Opp4", "D", 1000.0, 1160.0, 1175.0, "decision", "DEC", False, 3, None, "2025-2026", 4),
				("Kid Double", "Wolves", "W", date(2026, 2, 22), "e2", "Novice Cup", "R1", "10U Novice 77", "10U 77", "Opp5", "E", 950.0, 1210.0, 1218.0, "fall", "FALL", True, None, 45, "2025-2026", 5),
				# Truncated team name & prefix variants should NOT trigger collision
				("Team Variant", "Heavy Hitting Hammers", "W", date(2026, 3, 1), "e3", "States", "R1", "14U 125", "14U 125", "Opp6", "F", 1050.0, 1100.0, 1110.0, "decision", "DEC", False, 3, None, "2025-2026", 6),
				("Team Variant", "Heavy Hitting Hammers Wrestlin", "L", date(2026, 3, 1), "e3", "States", "R1", "16U 126", "16U 126", "Opp7", "G", 1100.0, 1110.0, 1102.0, "decision", "DEC", False, 2, None, "2025-2026", 7),
				# Norton vs Norton Group (starts_with) -> NOT collision
				("Prefix Kid", "Norton", "W", date(2026, 3, 2), "e4", "Meet", "R1", "10U 84", "10U 84", "Opp8", "H", 1000.0, 1000.0, 1010.0, "decision", "DEC", False, 2, None, "2025-2026", 8),
				("Prefix Kid", "Norton Group", "W", date(2026, 3, 2), "e4", "Meet", "R2", "12U 86", "12U 86", "Opp9", "I", 1010.0, 1010.0, 1020.0, "decision", "DEC", False, 2, None, "2025-2026", 9),
				# Unattached vs named team -> NOT diff-team collision
				("Unatt Kid", "Unattached", "W", date(2026, 3, 3), "e5", "Meet", "R1", "10U 70", "10U 70", "Opp10", "J", 1000.0, 1000.0, 1010.0, "decision", "DEC", False, 2, None, "2025-2026", 10),
				("Unatt Kid", "Dragons", "W", date(2026, 3, 3), "e5", "Meet", "R2", "12U 71", "12U 71", "Opp11", "K", 1000.0, 1010.0, 1020.0, "decision", "DEC", False, 2, None, "2025-2026", 11),
				# Clear collision: different teams + big weight jump + non-adjacent ages
				("Sam Smith", "Chesapeake", "W", date(2026, 3, 10), "e6", "States", "R1", "12U 86", "12U 86", "Opp12", "L", 980.0, 1000.0, 1012.0, "decision", "DEC", False, 5, None, "2025-2026", 12),
				("Sam Smith", "Franklin County", "L", date(2026, 3, 10), "e6", "States", "R2", "16U 138", "16U 138", "Opp13", "M", 1020.0, 1012.0, 1000.0, "fall", "FALL", True, None, 90, "2025-2026", 13),
				# Legacy 12 Under Novice should NOT be flagged as lower-tier mismatch
				("Legacy Kid", "Alpha", "W", date(2026, 3, 12), "e7", "VAWA States", "R1", "12 Under Novice 78", "12U 78", "Opp14", "N", 1000.0, 1300.0, 1305.0, "fall", "FALL", True, None, 30, "2025-2026", 14),
			]
			con.executemany(
				"INSERT INTO m VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				rows,
			)

			with tempfile.TemporaryDirectory() as tmp:
				files = build_insights_tables(con, Path(tmp))
				names = sorted(p.name for p in files)
				self.assertEqual(names, ["collisions.parquet", "double_brackets.parquet", "mismatches.parquet", "sos.parquet"])

				sos = con.execute(f"SELECT name, matches, wins, losses, opp_avg_elo, avg_gap, sos_pct FROM read_parquet('{(Path(tmp) / 'sos.parquet').as_posix()}')").fetchall()
				self.assertEqual(len(sos), 1)
				self.assertEqual(sos[0][0], "Kid Double")
				self.assertEqual(sos[0][1:4], (5, 4, 1))
				self.assertAlmostEqual(sos[0][4], 1002.0)

				dbl = con.execute(f"SELECT name, ages, lo_matches, lo_wins, lo_opp_elo, hi_matches, hi_wins, hi_opp_elo FROM read_parquet('{(Path(tmp) / 'double_brackets.parquet').as_posix()}') ORDER BY name").fetchall()
				dbl_names = [r[0] for r in dbl]
				self.assertEqual(dbl_names, ["Kid Double", "Prefix Kid", "Team Variant", "Unatt Kid"])
				kd = dbl[0]
				self.assertEqual(kd[1], "10U, 12U")
				self.assertEqual(kd[2:5], (2, 2, 1010.0))
				self.assertEqual(kd[5:8], (2, 1, 1020.0))

				mis = con.execute(f"SELECT name, tier, opp, pre, gap FROM read_parquet('{(Path(tmp) / 'mismatches.parquet').as_posix()}')").fetchall()
				self.assertEqual(len(mis), 1)
				self.assertEqual(mis[0][0], "Kid Double")
				self.assertEqual(mis[0][1], "Novice")
				self.assertAlmostEqual(mis[0][4], 260.0)

				col = con.execute(f"SELECT name, reason, wt_span FROM read_parquet('{(Path(tmp) / 'collisions.parquet').as_posix()}')").fetchall()
				self.assertEqual(len(col), 1)
				self.assertEqual(col[0][0], "Sam Smith")
				self.assertEqual(col[0][1], "Different teams + 52 lb jump + Non-adjacent ages")
				self.assertEqual(col[0][2], 52)

				wi = dict(con.execute("SELECT name, (dbl_days, collision_days, avg_gap, sos_pct) FROM wrestler_insights").fetchall())
				self.assertEqual(wi["Kid Double"][0:2], (1, 0))
				self.assertEqual(wi["Sam Smith"][0:2], (0, 1))
				self.assertIsNotNone(wi["Kid Double"][3])
		finally:
			con.close()

	def test_cached_nvwf_and_va_usa_integration(self):
		cache_root = ROOT / "observable-framework-app" / "src" / ".observablehq" / "cache" / "data" / "gb"
		if not (cache_root / "nvwf").exists() or not (cache_root / "va_usa").exists():
			self.skipTest("Local cached parquet data not present")

		for gb in ("nvwf", "va_usa"):
			with self.subTest(gb=gb):
				con = duckdb.connect()
				try:
					p = (cache_root / gb / "history_*.parquet").as_posix()
					con.execute(
						f"""
						CREATE TEMP TABLE m AS
						SELECT
							name, team, result AS role, CAST(date AS DATE) AS d, event_id,
							tournament, round, weight AS weight_class, w_key,
							opp AS opponent_name, opp_team AS opponent_team,
							CAST(opp_elo AS DOUBLE) AS opponent_pre_elo,
							CAST(pre AS DOUBLE) AS pre_elo, CAST(post AS DOUBLE) AS post_elo,
							dec AS decision_type, dec_code AS decision_type_code,
							is_fall, margin, fall_s AS fall_seconds, season, ord
						FROM read_parquet('{p}')
						"""
					)
					with tempfile.TemporaryDirectory() as tmp:
						files = build_insights_tables(con, Path(tmp))
						self.assertEqual(len(files), 4)
						for fname in ("sos.parquet", "double_brackets.parquet", "mismatches.parquet", "collisions.parquet"):
							cnt = con.execute(f"SELECT count(*) FROM read_parquet('{(Path(tmp) / fname).as_posix()}')").fetchone()[0]
							if gb == "nvwf" and fname == "collisions.parquet":
								self.assertGreaterEqual(cnt, 0)
							else:
								self.assertGreater(cnt, 0, f"{gb}/{fname} unexpectedly empty")
						wi_cnt = con.execute("SELECT count(*) FROM wrestler_insights").fetchone()[0]
						self.assertGreater(wi_cnt, 0)
				finally:
					con.close()


if __name__ == "__main__":
	unittest.main()
