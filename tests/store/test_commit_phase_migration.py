import json
import sqlite3
from pathlib import Path

from immich_gphotos.store.db import connect


def contents(conn):
    return {
        table: [
            {k: v for k, v in dict(row).items() if k != "commit_phase"}
            for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1")
        ]
        for table in ("asset", "setting", "cursor", "event", "album_map", "album_member")
    }


def test_real_v4_schema_upgrade_and_reopen_preserve_all_existing_receipts(tmp_path):
    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.executescript((Path(__file__).parents[1] / "fixtures/schema-v4.sql").read_text())
    conn.execute("PRAGMA journal_mode=WAL")
    for index, state in enumerate(("synced", "pending", "uploading", "failed", "ineligible")):
        conn.execute(
            "INSERT INTO asset (immich_id,checksum,filename,type,immich_updated_at,visibility,state,"
            "priority,first_seen_at,media_key,commit_started_at,motion_checksum,verified_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                f"generated-{index}",
                f"checksum-{index}",
                f"generated-{index}.jpg",
                "IMAGE",
                "2026-01-01T00:00:00Z",
                "timeline",
                state,
                2,
                "2026-01-01T00:00:00Z",
                f"existing-key-{index}" if index != 2 else None,
                "2026-01-01T00:01:00Z" if index in (2, 3) else None,
                "generated-motion" if index in (2, 3) else None,
                "2026-01-01T00:02:00Z" if index == 0 else None,
            ),
        )
    conn.execute("INSERT INTO setting VALUES ('generated-credential','generated-unused-placeholder')")
    conn.execute("INSERT INTO cursor VALUES ('backfill','generated-existing-checkpoint')")
    conn.execute("INSERT INTO event (ts,level,message) VALUES ('generated','info','retained event')")
    conn.execute("INSERT INTO album_map VALUES ('source-album','google-album','generated album',1,NULL)")
    conn.execute("INSERT INTO album_member VALUES ('source-album','generated-0','synced')")
    expected = json.dumps(contents(conn), sort_keys=True)
    conn.close()
    for _ in range(2):
        current = connect(path)
        assert json.dumps(contents(current), sort_keys=True) == expected
        assert current.execute("SELECT COUNT(*) FROM asset WHERE commit_phase IS NOT NULL").fetchone()[0] == 0
        uncertain = current.execute("SELECT COUNT(*) FROM asset WHERE commit_started_at IS NOT NULL")
        assert uncertain.fetchone()[0] == 2
        assert current.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        current.close()
