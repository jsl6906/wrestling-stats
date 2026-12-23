"""
Shared DuckDB SQL helpers and Parquet exporter for Schedule & Data Insights.

Computes strength-of-schedule (SOS), double-bracketing (same-day multi-age entries),
high-Elo lower-division mismatches, and suspected name collisions against a materialized
DuckDB TEMP TABLE `m` (see observable-framework-app/src/data/gb/[gov_body].zip.py).
"""

from __future__ import annotations

from pathlib import Path


def age_bucket_sql(weight_col: str = "weight_class", tournament_col: str = "tournament") -> str:
	"""Classify a match into a youth/age bucket from weight_class, falling back to tournament session."""
	w = f"lower(coalesce({weight_col}, ''))"
	t = f"lower(coalesce({tournament_col}, ''))"
	return f"""(CASE
		WHEN regexp_matches({w}, '\\b(6u|6\\s*under)\\b') THEN '6U'
		WHEN regexp_matches({w}, '\\b(8u|8\\s*under|bantam)\\b') THEN '8U'
		WHEN regexp_matches({w}, '\\b(10u|10\\s*under|intermediate|midget)\\b') THEN '10U'
		WHEN regexp_matches({w}, '\\b(12u|12\\s*under)\\b') THEN '12U'
		WHEN regexp_matches({w}, '\\b(14u|14\\s*under|schoolboy|schoolgirl|middle\\s+school)\\b') THEN '14U'
		WHEN regexp_matches({w}, '\\b(16u|16\\s*under|cadet)\\b') THEN '16U'
		WHEN regexp_matches({w}, '\\b(18u|usa\\s+junior|junior)\\b')
			AND NOT regexp_matches({w}, '\\bjunior\\s+varsity\\b') THEN 'Junior'
		WHEN regexp_matches({t}, '\\b(bantam|ban/mid|mids)\\b') THEN 'Ban/Mid'
		WHEN regexp_matches({t}, '\\bjuniors?\\b')
			AND NOT regexp_matches({t}, '\\bjunior\\s+varsity\\b') THEN 'Juniors'
		WHEN regexp_matches({t}, 'int/s|int/sen|\\bseniors?\\b') THEN 'Int/Srs'
		ELSE NULL
	END)"""


def age_ord_sql(weight_col: str = "weight_class", tournament_col: str = "tournament") -> str:
	"""Numeric ordering of age buckets so adjacent vs. non-adjacent jumps can be distinguished."""
	w = f"lower(coalesce({weight_col}, ''))"
	t = f"lower(coalesce({tournament_col}, ''))"
	return f"""(CASE
		WHEN regexp_matches({w}, '\\b(6u|6\\s*under)\\b') THEN 1
		WHEN regexp_matches({w}, '\\b(8u|8\\s*under|bantam)\\b') THEN 2
		WHEN regexp_matches({w}, '\\b(10u|10\\s*under|intermediate|midget)\\b') THEN 3
		WHEN regexp_matches({w}, '\\b(12u|12\\s*under)\\b') THEN 4
		WHEN regexp_matches({w}, '\\b(14u|14\\s*under|schoolboy|schoolgirl|middle\\s+school)\\b') THEN 5
		WHEN regexp_matches({w}, '\\b(16u|16\\s*under|cadet)\\b') THEN 6
		WHEN regexp_matches({w}, '\\b(18u|usa\\s+junior|junior)\\b')
			AND NOT regexp_matches({w}, '\\bjunior\\s+varsity\\b') THEN 7
		WHEN regexp_matches({t}, '\\b(bantam|ban/mid|mids)\\b') THEN 2
		WHEN regexp_matches({t}, '\\bjuniors?\\b')
			AND NOT regexp_matches({t}, '\\bjunior\\s+varsity\\b') THEN 3
		WHEN regexp_matches({t}, 'int/s|int/sen|\\bseniors?\\b') THEN 4
		ELSE NULL
	END)"""


def weight_approx_sql(weight_col: str = "weight_class") -> str:
	"""Approximate numeric weight for same-day weight-jump detection.

	Excludes NVWF scramble ranges and explicit hyphen/slash ranges so overlapping
	scramble brackets are not misclassified as weight jumps.
	"""
	return f"""(CASE
		WHEN {weight_col} IS NULL THEN NULL
		WHEN regexp_matches({weight_col}, '(?i)scramble') THEN NULL
		WHEN regexp_matches({weight_col}, '\\d{{2,3}}\\s*[-/]\\s*\\d{{2,3}}\\s*[A-Za-z]?\\s*$') THEN NULL
		WHEN regexp_matches({weight_col}, '(?i)\\b(hwt|heavy)') THEN 285
		WHEN regexp_matches({weight_col}, '(\\d{{2,3}})\\s*(?:[A-Za-z]|lbs?\\.?)?\\s*$') THEN
			CASE
				WHEN TRY_CAST(regexp_extract({weight_col}, '(\\d{{2,3}})\\s*(?:[A-Za-z]|lbs?\\.?)?\\s*$', 1) AS INTEGER) BETWEEN 30 AND 300
				THEN TRY_CAST(regexp_extract({weight_col}, '(\\d{{2,3}})\\s*(?:[A-Za-z]|lbs?\\.?)?\\s*$', 1) AS INTEGER)
				ELSE NULL
			END
		ELSE NULL
	END)"""


def lower_tier_sql(weight_col: str = "weight_class", tournament_col: str = "tournament") -> str:
	"""Identify beginner/lower-tier divisions, excluding legacy '12 Under Novice' age labels."""
	w = f"lower(coalesce({weight_col}, ''))"
	txt = f"lower(coalesce({weight_col}, '') || ' ' || coalesce({tournament_col}, ''))"
	return f"""(CASE
		WHEN regexp_matches({w}, '\\b12\\s*under\\s+novice\\b') THEN NULL
		WHEN regexp_matches({txt}, '\\bnovice\\b') THEN 'Novice'
		WHEN regexp_matches({txt}, '\\bbronze\\b') THEN 'Bronze'
		WHEN regexp_matches({txt}, '\\b(jv|junior\\s+varsity)\\b') THEN 'JV'
		WHEN regexp_matches({txt}, '\\brookie\\b') THEN 'Rookie'
		WHEN regexp_matches({txt}, '\\bbeginner\\b') THEN 'Beginner'
		ELSE NULL
	END)"""


def build_insights_tables(con, out_dir: Path) -> list[Path]:
	"""Build sos, double_brackets, mismatches, and collisions Parquets from TEMP TABLE `m`.

	Also leaves TEMP TABLE `wrestler_insights` in `con` for joining into wrestlers.parquet.
	"""
	out_dir.mkdir(parents=True, exist_ok=True)

	con.execute(
		f"""--sql
		CREATE OR REPLACE TEMP TABLE _m_ins AS
		SELECT
			*,
			{age_bucket_sql('weight_class', 'tournament')} AS age_bucket,
			{age_ord_sql('weight_class', 'tournament')} AS age_ord,
			{weight_approx_sql('weight_class')} AS wt_approx,
			{lower_tier_sql('weight_class', 'tournament')} AS lower_tier,
			CASE
				WHEN team IS NULL OR trim(team) = '' THEN NULL
				WHEN lower(trim(team)) IN ('none', 'unattached', 'independent', 'una') THEN NULL
				ELSE lower(trim(team))
			END AS clean_team
		FROM m
		"""
	)

	con.execute(
		"""--sql
		CREATE OR REPLACE TEMP TABLE _day_flags AS
		WITH g AS (
			SELECT
				season,
				d,
				name,
				CAST(count(*) AS INTEGER) AS matches,
				count(DISTINCT clean_team) FILTER (WHERE clean_team IS NOT NULL) AS n_teams,
				count(DISTINCT left(regexp_replace(clean_team, '[^a-z0-9]', '', 'g'), 8))
					FILTER (WHERE clean_team IS NOT NULL) AS n_prefix,
				min(clean_team) FILTER (WHERE clean_team IS NOT NULL) AS min_team,
				max(clean_team) FILTER (WHERE clean_team IS NOT NULL) AS max_team,
				min(wt_approx) AS min_wt,
				max(wt_approx) AS max_wt,
				max(wt_approx) - min(wt_approx) AS wt_span,
				count(DISTINCT age_bucket) FILTER (WHERE age_bucket IS NOT NULL) AS n_ages,
				min(age_ord) AS min_age_ord,
				max(age_ord) AS max_age_ord,
				max(age_ord) - min(age_ord) AS age_span
			FROM _m_ins
			GROUP BY season, d, name
		),
		f AS (
			SELECT
				*,
				(n_teams >= 2 AND n_prefix >= 2 AND NOT starts_with(max_team, min_team)) AS is_diff_team,
				(wt_span IS NOT NULL AND wt_span >= 15) AS is_wt_jump,
				(age_span IS NOT NULL AND age_span >= 2) AS is_age_jump
			FROM g
		)
		SELECT
			*,
			(is_diff_team OR is_wt_jump OR is_age_jump) AS is_collision,
			(NOT (is_diff_team OR is_wt_jump OR is_age_jump) AND n_ages >= 2 AND age_span = 1) AS is_double_bracket
		FROM f
		"""
	)

	files: list[Path] = []

	def export(name: str, sql: str) -> None:
		path = out_dir / name
		con.execute(f"CREATE OR REPLACE TEMP TABLE _out_ins AS {sql}")
		con.execute(f"COPY _out_ins TO '{path.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
		files.append(path)

	# 1. Strength of schedule per (season, wrestler) with >=5 matches having opponent Elo
	export(
		"sos.parquet",
		"""--sql
		WITH agg AS (
			SELECT
				season,
				name,
				arg_max(team, ord) FILTER (WHERE team IS NOT NULL) AS team,
				arg_max(w_key, ord) FILTER (WHERE w_key IS NOT NULL) AS w_key,
				arg_max(age_bucket, ord) FILTER (WHERE age_bucket IS NOT NULL) AS age_group,
				CAST(count(*) AS INTEGER) AS matches,
				CAST(count(*) FILTER (WHERE role = 'W') AS INTEGER) AS wins,
				CAST(count(*) FILTER (WHERE role = 'L') AS INTEGER) AS losses,
				round(arg_max(post_elo, ord), 1) AS end_elo,
				round(avg(pre_elo) FILTER (WHERE opponent_pre_elo IS NOT NULL), 1) AS avg_pre,
				round(avg(opponent_pre_elo), 1) AS opp_avg_elo,
				round(avg(pre_elo - opponent_pre_elo) FILTER (WHERE opponent_pre_elo IS NOT NULL), 1) AS avg_gap,
				round(100.0 * avg(CASE WHEN pre_elo - opponent_pre_elo >= 200 THEN 1.0 ELSE 0.0 END)
					FILTER (WHERE opponent_pre_elo IS NOT NULL), 1) AS pct_200plus,
				count(opponent_pre_elo) AS opp_n
			FROM _m_ins
			GROUP BY season, name
			HAVING count(*) >= 5 AND count(opponent_pre_elo) >= 5
		)
		SELECT
			season, name, team, w_key, age_group, matches, wins, losses,
			end_elo, avg_pre, opp_avg_elo, avg_gap, pct_200plus,
			round(100.0 * percent_rank() OVER (PARTITION BY season ORDER BY opp_avg_elo), 1) AS sos_pct
		FROM agg
		ORDER BY season DESC, avg_gap DESC, name
		""",
	)

	# 2. Genuine double-bracketing days (same-day adjacent age groups, no collision flags)
	export(
		"double_brackets.parquet",
		"""--sql
		SELECT
			f.season,
			CAST(f.d AS VARCHAR) AS date,
			f.name,
			arg_max(mi.team, mi.ord) FILTER (WHERE mi.team IS NOT NULL) AS team,
			array_to_string(list_sort(list(DISTINCT mi.age_bucket) FILTER (WHERE mi.age_bucket IS NOT NULL)), ', ') AS ages,
			array_to_string(list_sort(list(DISTINCT mi.weight_class) FILTER (WHERE mi.weight_class IS NOT NULL)), ', ') AS weights,
			array_to_string(list_sort(list(DISTINCT mi.tournament) FILTER (WHERE mi.tournament IS NOT NULL)), ' | ') AS tournaments,
			f.matches,
			CAST(count(*) FILTER (WHERE mi.age_ord = f.min_age_ord) AS INTEGER) AS lo_matches,
			CAST(count(*) FILTER (WHERE mi.age_ord = f.min_age_ord AND mi.role = 'W') AS INTEGER) AS lo_wins,
			round(avg(mi.opponent_pre_elo) FILTER (WHERE mi.age_ord = f.min_age_ord), 1) AS lo_opp_elo,
			CAST(count(*) FILTER (WHERE mi.age_ord = f.max_age_ord) AS INTEGER) AS hi_matches,
			CAST(count(*) FILTER (WHERE mi.age_ord = f.max_age_ord AND mi.role = 'W') AS INTEGER) AS hi_wins,
			round(avg(mi.opponent_pre_elo) FILTER (WHERE mi.age_ord = f.max_age_ord), 1) AS hi_opp_elo,
			round(avg(mi.pre_elo), 1) AS avg_pre,
			round(avg(mi.pre_elo - mi.opponent_pre_elo) FILTER (WHERE mi.opponent_pre_elo IS NOT NULL), 1) AS avg_gap
		FROM _day_flags f
		JOIN _m_ins mi ON mi.season = f.season AND mi.d = f.d AND mi.name = f.name
		WHERE f.is_double_bracket
		GROUP BY f.season, f.d, f.name, f.matches, f.min_age_ord, f.max_age_ord
		ORDER BY f.d DESC, f.name
		""",
	)

	# 3. High-Elo (pre >= 1200) entries in Novice / Bronze / JV / Rookie / Beginner divisions
	export(
		"mismatches.parquet",
		"""--sql
		SELECT
			season,
			CAST(d AS VARCHAR) AS date,
			name,
			team,
			lower_tier AS tier,
			tournament,
			weight_class AS weight,
			opponent_name AS opp,
			round(pre_elo, 1) AS pre,
			CAST(round(opponent_pre_elo) AS INTEGER) AS opp_elo,
			round(pre_elo - opponent_pre_elo, 1) AS gap,
			role AS result,
			coalesce(decision_type_code, decision_type) AS dec
		FROM _m_ins
		WHERE lower_tier IS NOT NULL AND pre_elo >= 1200
		ORDER BY d DESC, gap DESC NULLS LAST, name
		""",
	)

	# 4. Possible name collisions (different teams, >=15 lb jump, or non-adjacent age jump same day)
	export(
		"collisions.parquet",
		"""--sql
		SELECT
			f.season,
			CAST(f.d AS VARCHAR) AS date,
			f.name,
			array_to_string(
				list_filter([
					CASE WHEN f.is_diff_team THEN 'Different teams' END,
					CASE WHEN f.is_wt_jump THEN CAST(f.wt_span AS VARCHAR) || ' lb jump' END,
					CASE WHEN f.is_age_jump THEN 'Non-adjacent ages' END
				], x -> x IS NOT NULL),
				' + '
			) AS reason,
			array_to_string(list_sort(list(DISTINCT mi.team) FILTER (WHERE mi.team IS NOT NULL)), ' / ') AS teams,
			array_to_string(list_sort(list(DISTINCT mi.weight_class) FILTER (WHERE mi.weight_class IS NOT NULL)), ', ') AS weights,
			array_to_string(list_sort(list(DISTINCT mi.tournament) FILTER (WHERE mi.tournament IS NOT NULL)), ' | ') AS tournaments,
			f.matches,
			CAST(f.wt_span AS INTEGER) AS wt_span
		FROM _day_flags f
		JOIN _m_ins mi ON mi.season = f.season AND mi.d = f.d AND mi.name = f.name
		WHERE f.is_collision
		GROUP BY f.season, f.d, f.name, f.is_diff_team, f.is_wt_jump, f.is_age_jump, f.wt_span, f.matches
		ORDER BY f.d DESC, f.name
		""",
	)

	# Career summary per wrestler for joining into wrestlers.parquet
	con.execute(
		"""--sql
		CREATE OR REPLACE TEMP TABLE wrestler_insights AS
		WITH opp_agg AS (
			SELECT
				name,
				round(avg(opponent_pre_elo), 1) AS opp_avg_elo,
				round(avg(pre_elo - opponent_pre_elo) FILTER (WHERE opponent_pre_elo IS NOT NULL), 1) AS avg_gap,
				count(opponent_pre_elo) AS opp_n
			FROM _m_ins
			GROUP BY name
		),
		pct AS (
			SELECT
				name,
				avg_gap,
				round(100.0 * percent_rank() OVER (ORDER BY opp_avg_elo), 1) AS sos_pct
			FROM opp_agg
			WHERE opp_n >= 5
		),
		flags AS (
			SELECT
				name,
				CAST(count(*) FILTER (WHERE is_double_bracket) AS INTEGER) AS dbl_days,
				CAST(count(*) FILTER (WHERE is_collision) AS INTEGER) AS collision_days
			FROM _day_flags
			GROUP BY name
		)
		SELECT
			coalesce(f.name, p.name) AS name,
			p.avg_gap,
			p.sos_pct,
			CAST(coalesce(f.dbl_days, 0) AS INTEGER) AS dbl_days,
			CAST(coalesce(f.collision_days, 0) AS INTEGER) AS collision_days
		FROM flags f
		FULL OUTER JOIN pct p ON p.name = f.name
		"""
	)

	return files
