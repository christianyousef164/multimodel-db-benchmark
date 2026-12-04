"""Supplementary experiments, separate from the original formal benchmark.
Run in the existing project root. Only the exact W2 review-status IDs are
updated and restored. No reloads, index changes, deletions or automatic retries.
"""
import argparse
import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, stdev
from time import perf_counter
from uuid import uuid4
from zipfile import ZipFile, ZIP_DEFLATED

import benchmark as b
import psycopg
from psycopg.rows import dict_row
from surrealdb import RecordID, Surreal

UPDATES = {
    'where': 'UPDATE events SET review_status=$status WHERE id IN $ids RETURN NONE;',
    'direct': 'UPDATE $ids SET review_status=$status RETURN NONE;',
}
RUNS = 6


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def compare_updates(db, size, originals, record):
    ids = [RecordID('events', row['event_id']) for row in originals]
    require(len(ids) == 100 and len({row['event_id'] for row in originals}) == 100,
            'Expected exactly 100 distinct update targets')
    require(all(row['review_status'] == 'unreviewed' for row in originals),
            'Unexpected original status; no update attempted')
    baseline = b.event_contents(originals)
    changed = b.event_contents([dict(row, review_status='reviewed') for row in originals])

    def query(q, **params):
        return db.query(q, params).first()

    def fetch():
        return b.event_contents(query('SELECT * FROM $ids;', ids=ids))

    def reviewed_count():
        rows = query("SELECT count() AS total FROM events WHERE review_status = 'reviewed' GROUP ALL;")
        return rows[0]['total'] if rows else 0

    require(fetch() == baseline, 'Update baseline mismatch; stop before writes')
    require(reviewed_count() == 0, 'Unexpected reviewed records; stop before writes')
    samples = {name: [] for name in UPDATES}
    for repetition in range(1, RUNS + 1):
        # Alternate order to reduce systematic first/second-position effects.
        # Test the direct form first at 1K, before it is used for restoration.
        order = ('direct', 'where') if repetition % 2 else ('where', 'direct')
        for variant in order:
            elapsed = None
            require(fetch() == baseline, 'Update baseline mismatch')
            try:
                start = perf_counter()
                query(UPDATES[variant], ids=ids, status='reviewed')
                elapsed = (perf_counter() - start) * 1000
                require(fetch() == changed, 'Changed records differ from expected contents')
                # Verify the total effect during each variant's excluded warmup.
                if repetition == 1:
                    require(reviewed_count() == 100, 'Unexpected number of reviewed events')
                # Same restoration query for both variants, outside timing.
                query(UPDATES['direct'], ids=ids, status='unreviewed')
                require(fetch() == baseline, 'Restoration failed')
            except BaseException:
                record('surrealdb', size, variant, repetition, elapsed, 'failed')
                print(f'STOP: SurrealDB {size:,} {variant} run {repetition}; inspect the saved original IDs before any retry.', flush=True)
                raise
            record('surrealdb', size, variant, repetition, elapsed, 'pass')
            if repetition > 1:
                samples[variant].append(elapsed)
    require(reviewed_count() == 0 and fetch() == baseline, 'Final write baseline mismatch')
    for name, times in samples.items():
        print(f'SurrealDB W2 {size:>9,} {name:>6}: {mean(times):.3f} ms (SD {stdev(times):.3f}) | restored', flush=True)
    return {name: {'mean_ms': mean(times), 'sd_ms': stdev(times), 'n': len(times)}
            for name, times in samples.items()}


def postgres_q5(folder, meta, record):
    result = {}
    with psycopg.connect(host='127.0.0.1', port=5433, dbname='multimodel',
                         user='benchmark', password=os.environ['POSTGRES_PASSWORD'],
                         row_factory=dict_row, autocommit=True) as db:
        db.execute('SET default_transaction_read_only = on')
        db.execute('SET synchronous_commit = on')
        settings = {r['name']: r['setting'] for r in db.execute("""
            SELECT name, setting FROM pg_settings WHERE name IN
            ('server_version','fsync','synchronous_commit','full_page_writes',
             'shared_buffers','work_mem','max_parallel_workers_per_gather')
        """).fetchall()}
        for size in (100000, 1000000):
            formal = meta['settings'][str(size)]['postgres']
            require(all(formal[k] == v for k, v in settings.items()), 'PostgreSQL settings changed')
            db.execute(f'SET search_path TO gdelt_{size}')
            expected_count = meta['expected_read_counts'][str(size)]['Q5']
            answer = None
            times = []
            for repetition in range(1, RUNS + 1):
                start = perf_counter()
                rows = db.execute(b.SQL['Q5']).fetchall()
                elapsed = (perf_counter() - start) * 1000
                values = sorted(r['event_id'] for r in rows)
                require(len(values) == expected_count and len(set(values)) == expected_count,
                        'Q5 result count or uniqueness mismatch')
                if answer is None:
                    answer = values
                require(values == answer, 'Q5 answers changed between repetitions')
                record('postgres', size, 'Q5', repetition, elapsed, 'pass')
                if repetition > 1:
                    times.append(elapsed)
            plan = '\n'.join(r['QUERY PLAN'] for r in db.execute(
                'EXPLAIN (ANALYZE, BUFFERS, SETTINGS) ' + b.SQL['Q5']).fetchall())
            (folder / f'postgres_Q5_{size}_warm_plan.txt').write_text(plan + '\n', encoding='utf-8')
            result[str(size)] = {'mean_ms': mean(times), 'sd_ms': stdev(times),
                                 'n': len(times), 'result_count': expected_count}
            print(f'\nPostgreSQL Q5 {size:,}: {mean(times):.3f} ms (SD {stdev(times):.3f})', flush=True)
            for line in plan.splitlines():
                if any(word in line for word in ('Join', 'Nested Loop', 'Seq Scan', 'Index Scan', 'Execution Time:', 'Planning Time:')):
                    print(line, flush=True)
    return result


def surreal_w2(meta, record):
    config = json.loads(b.cmd('docker', 'inspect', 'multimodel-surrealdb'))[0]['Config']
    env = dict(s.split('=', 1) for s in config['Env'] if '=' in s)
    path = [s for s in config['Cmd'] if s.startswith('surrealkv:')]
    sync = env.get('SURREAL_DATASTORE_SYNC', env.get('SURREAL_DATASTORE_SYNC_DATA', 'every'))
    runtime = b.cmd('docker', 'exec', 'multimodel-surrealdb', '/surreal', 'version')
    require(sync == 'every' and len(path) == 1 and '?' not in path[0],
            'Unexpected SurrealKV synchronization policy')
    result = {}
    with Surreal('ws://127.0.0.1:8001') as db:
        db.signin({'username': os.environ['SURREAL_USER'], 'password': os.environ['SURREAL_PASS']})
        for size in b.SIZES:
            settings = meta['settings'][str(size)]['surrealdb']
            require(settings['server_version'] == runtime and settings['storage_path'] == path[0]
                    and settings['sync'] == sync, 'SurrealDB settings differ from formal run')
            db.use('gdelt', f'gdelt_{size}')
            result[str(size)] = compare_updates(db, size, meta['update_originals'][str(size)], record)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('metadata', type=Path)
    args = parser.parse_args()
    meta = json.loads(args.metadata.read_text(encoding='utf-8'))
    require(meta['kind'] == 'formal' and meta['status'] == 'passed', 'Expected completed formal run')
    require(b.digest(Path('benchmark.py')) == meta['source_sha256']['benchmark.py'],
            'Benchmark source differs from measured revision')
    b.load_dotenv('.env')
    services = set(b.cmd('docker', 'compose', 'ps', '-a', '--services').splitlines())
    require(set(b.ENGINES) <= services, 'Missing project container; not creating one')
    initial = b.running().intersection(b.ENGINES)
    project_names = {f'multimodel-{e}' for e in b.ENGINES}
    others = set(b.cmd('docker', 'ps', '--format', '{{.Names}}').splitlines()) - project_names
    require(not others, f'Other containers running: {sorted(others)}. Stop them yourself if safe.')
    tag = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid4().hex[:8]
    folder = Path('results') / ('followup_' + tag)
    folder.mkdir(parents=True, exist_ok=False)
    info = {'kind': 'supplementary_query_optimization', 'status': 'running',
            'formal_metadata': str(args.metadata), 'formal_metadata_sha256': b.digest(args.metadata),
            'formal_git_commit': meta['git_commit'], 'original_updates': meta['update_originals'],
            'queries': UPDATES, 'runs': RUNS, 'warmup': 1,
            'cleanup': 'direct record IDs outside timing; stop on failure',
            'order': 'alternate direct/where, then where/direct', 'results': {}}

    def save():
        (folder / 'followup.json').write_text(json.dumps(info, indent=2) + '\n', encoding='utf-8')

    save()
    print('Follow-up output:', folder, flush=True)
    try:
        with (folder / 'raw.csv').open('x', newline='', encoding='utf-8') as file:
            writer = csv.writer(file)
            writer.writerow(['engine', 'size', 'variant', 'run', 'warmup', 'elapsed_ms', 'status'])
            file.flush()

            def record(engine, size, variant, run, elapsed, status):
                writer.writerow([engine, size, variant, run, run == 1, elapsed, status])
                file.flush()

            for engine, action in (
                ('postgres', lambda: postgres_q5(folder, meta, record)),
                ('surrealdb', lambda: surreal_w2(meta, record)),
            ):
                b.compose('stop', *b.ENGINES)
                b.compose('start', '--wait', engine)
                require(b.running().intersection(b.ENGINES) == {engine}, 'Project isolation failed')
                info['results'][engine] = action()
                save()
        b.compose('stop', *b.ENGINES)
        if initial:
            b.compose('start', '--wait', *[e for e in b.ENGINES if e in initial])
        info['status'] = 'passed'
        save()
    except BaseException:
        info['status'] = 'failed_inspect_before_retry'
        save()
        print('STOP: evidence and original update records saved in', folder, flush=True)
        print('No automatic retry. Inspect the database state before continuing.', flush=True)
        raise
    output = Path('results') / (folder.name + '.zip')
    with ZipFile(output, 'x', compression=ZIP_DEFLATED) as archive:
        for path in sorted(folder.iterdir()):
            archive.write(path, path.name)
    print('\nFOLLOW-UP PASSED. Original benchmark unchanged.', flush=True)
    print('Upload:', output.resolve(), flush=True)


if __name__ == '__main__':
    main()
