"""Incremental ingestion. Implement TODO 2; transaction and error shell supplied."""
from common import CACHE, connect, path_for, fingerprint, transform, copy_trips
from policy import choose_action, months_between


def apply_month(cur, month, filename, checksum, source_rows, cleaned, fail_after_delete=False):
    cur.execute("DELETE FROM raw.yellow_taxi_trips WHERE source_month=%s", (month,))
    if fail_after_delete:
        raise RuntimeError("Simulated failure after DELETE")
    copy_trips(cur, cleaned, month, filename)
    cur.execute("SELECT count(*) FROM raw.yellow_taxi_trips WHERE source_month=%s", (month,))
    loaded = cur.fetchone()[0]
    if loaded != len(cleaned):
        raise RuntimeError("Loaded count differs from accepted count")
    cur.execute(
        """
        INSERT INTO meta.loaded_files
        (source_month, source_file, checksum, source_rows,
         accepted_rows, loaded_rows, completed_at)
        VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp())
        ON CONFLICT (source_month) DO UPDATE SET
        source_file=EXCLUDED.source_file,
        checksum=EXCLUDED.checksum,
        source_rows=EXCLUDED.source_rows,
        accepted_rows=EXCLUDED.accepted_rows,
        loaded_rows=EXCLUDED.loaded_rows,
        completed_at=EXCLUDED.completed_at
        """,
        (month, filename, checksum, source_rows, len(cleaned), loaded),
    )

def load_month(month, env_file, cache=CACHE, force=False,
               fail_after_delete=False):
    path = path_for(month, cache)
    try:
        with connect(env_file) as conn, conn.cursor() as cur:
            # Lock the logical source month before inspecting the ledger/file.
            cur.execute('SELECT pg_advisory_xact_lock(%s, %s)',
                        (40204, month.year * 100 + month.month))
            if not path.is_file():
                raise FileNotFoundError(f'Local sample missing: {path}. Run setup first.')
            checksum = fingerprint(path)
            cur.execute('SELECT checksum FROM meta.loaded_files WHERE source_month=%s', (month,))
            row = cur.fetchone()
            action = choose_action(row[0] if row else None, checksum, force)
            if action != 'SKIP':
                source_rows, cleaned = transform(path)
                apply_month(cur, month, path.name, checksum, source_rows,
                            cleaned, fail_after_delete)
        # Only announce success after the connection context commits.
        print(f'{month:%Y-%m}: {action}')
        return action
    except Exception as exc:
        # Rollback has already happened. Preserve successful ledger entries.
        try:
            with connect(env_file) as conn, conn.cursor() as cur:
                cur.execute('INSERT INTO meta.ingestion_failures (source_month,error_type) VALUES (%s,%s)',
                            (month, type(exc).__name__))
        except Exception:
            print('Could not record failure in database')
        raise


def run_range(start, end, env_file, **options):
    for month in months_between(start, end):
        load_month(month, env_file, **options)