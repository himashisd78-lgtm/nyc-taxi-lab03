"""Incremental ingestion. Implement TODO 2; transaction and error shell supplied."""
from common import CACHE, connect, path_for, fingerprint, transform, copy_trips
from policy import choose_action, months_between


def apply_month(cur, month, filename, checksum, source_rows,
                cleaned, fail_after_delete=False):
    # TODO 2: replace only this source month, verify rows, record success.
    # The caller owns the transaction. Never commit here.
    raise NotImplementedError('Implement TODO 2 in the lab manual')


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
    # TODO 3: iterate inclusive months; stop on first failure.
    raise NotImplementedError('Implement TODO 3 in the lab manual')
