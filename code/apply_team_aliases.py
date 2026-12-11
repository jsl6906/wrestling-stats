"""Preview or transactionally apply approved team aliases to existing display fields."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from psycopg import sql

try:
    from .config import GOV_BODY
    from .db import get_pg_connection
    from .team_aliases import DECISIONS_PATH, load_team_aliases, normalize_team_key
except ImportError:
    from config import GOV_BODY
    from db import get_pg_connection
    from team_aliases import DECISIONS_PATH, load_team_aliases, normalize_team_key


TEAM_FIELDS = (
    ("matches", ("match_id",), ("winner_team", "loser_team")),
    ("wrestler_history", ("match_id", "role"), ("team", "opponent_team")),
    ("wrestlers", ("gov_body", "name"), ("last_team",)),
    ("placements", ("placement_id",), ("team",)),
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Apply changes; otherwise only preview counts")
    parser.add_argument("--backup", type=Path, help="New JSONL backup file; required with --apply")
    args = parser.parse_args()
    if args.apply and args.backup is None:
        parser.error("--apply requires --backup pointing to a new file")
    mapping = load_team_aliases().get(GOV_BODY, {})
    changes = 0

    with get_pg_connection(autocommit=False) as conn:
        if args.apply:
            conn.execute(
                "LOCK TABLE matches, wrestler_history, wrestlers, placements IN SHARE ROW EXCLUSIVE MODE"
            )
        selections = [
            sql.SQL("SELECT {} AS team FROM {} WHERE gov_body = %s").format(
                sql.Identifier(field), sql.Identifier(table)
            )
            for table, _, fields in TEAM_FIELDS
            for field in fields
        ]
        rows = conn.execute(
            sql.SQL("SELECT DISTINCT team FROM ({}) AS teams WHERE team IS NOT NULL").format(
                sql.SQL(" UNION ALL ").join(selections)
            ),
            [GOV_BODY] * len(selections),
        ).fetchall()
        updates = [
            (team, mapping[normalize_team_key(team)])
            for (team,) in rows
            if normalize_team_key(team) in mapping and team != mapping[normalize_team_key(team)]
        ]
        conn.execute(
            "CREATE TEMP TABLE team_alias_updates (observed_team TEXT PRIMARY KEY, canonical_team TEXT NOT NULL) "
            "ON COMMIT DROP"
        )
        with conn.cursor() as cursor:
            cursor.executemany("INSERT INTO team_alias_updates VALUES (%s, %s)", updates)

        backup = None
        try:
            if args.apply:
                backup = args.backup.open("x", encoding="utf-8")
                backup.write(json.dumps({
                    "gov_body": GOV_BODY,
                    "decisions_sha256": hashlib.sha256(DECISIONS_PATH.read_bytes()).hexdigest(),
                }) + "\n")
            for table, keys, fields in TEAM_FIELDS:
                for field in fields:
                    join = sql.SQL(
                        "FROM {} AS t JOIN team_alias_updates AS a ON t.{} = a.observed_team "
                        "WHERE t.gov_body = %s"
                    ).format(sql.Identifier(table), sql.Identifier(field))
                    count = conn.execute(sql.SQL("SELECT COUNT(*) ") + join, [GOV_BODY]).fetchone()[0]
                    print(f"{GOV_BODY} {table}.{field}: {count}")
                    changes += count
                    if not args.apply or count == 0:
                        continue
                    select = sql.SQL("SELECT {}, t.{}, a.canonical_team ").format(
                        sql.SQL(", ").join(sql.Identifier("t", key) for key in keys),
                        sql.Identifier(field),
                    ) + join
                    with conn.cursor(name=f"backup_{table}_{field}") as cursor:
                        cursor.execute(select, [GOV_BODY])
                        for row in cursor:
                            backup.write(json.dumps({
                                "table": table,
                                "column": field,
                                "key": dict(zip(keys, row[:len(keys)])),
                                "before": row[-2],
                                "after": row[-1],
                            }) + "\n")
                    result = conn.execute(
                        sql.SQL(
                            "UPDATE {} AS t SET {} = a.canonical_team FROM team_alias_updates AS a "
                            "WHERE t.gov_body = %s AND t.{} = a.observed_team"
                        ).format(
                            sql.Identifier(table), sql.Identifier(field), sql.Identifier(field)
                        ),
                        [GOV_BODY],
                    )
                    if result.rowcount != count:
                        raise RuntimeError(f"{table}.{field}: expected {count} updates, got {result.rowcount}")
            if backup is not None:
                backup.flush()
                os.fsync(backup.fileno())
        finally:
            if backup is not None:
                backup.close()

    print(f"{'Applied' if args.apply else 'Previewed'} {changes} team-field changes for {GOV_BODY}")


if __name__ == "__main__":
    main()
