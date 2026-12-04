"""Non-destructive Day 3 preflight for the existing benchmark project.
Run from the project root with its existing virtual environment active.
Only project containers are started/stopped. No database writes, reloads,
index creation, package installs or file deletions are performed.
"""
import json
import os
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from load_scaled_data import TABLES, KEYS, FIELDS, FILTER_FIELDS
from arango import ArangoClient
from dotenv import load_dotenv
import psycopg
from psycopg.rows import dict_row
from surrealdb import Surreal, RecordID

EXPECTED = {
    1000: (1000, 5851, 12162),
    10000: (10000, 21281, 69668),
    100000: (100000, 46760, 287246),
    1000000: (1000000, 409663, 2592390),
}
ENGINES = ('postgres', 'arangodb', 'surrealdb')
READ_TESTS = ('fundamental_queries.py', 'check_results.py', 'advanced_queries.py')
REQUIRED = (*READ_TESTS, 'prepare_scaled_data.py', 'load_scaled_data.py',
            'resume_arango_1m.py', 'write_queries.py', 'requirements.txt', 'compose.yaml', '.env')


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def command(*args, capture=False):
    result = subprocess.run(args, check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout.strip() if capture else None


def compose(*args, capture=False):
    return command('docker', 'compose', *args, capture=capture)


def file_checks():
    print('\n=== Environment and source files ===', flush=True)
    for filename in REQUIRED:
        require(Path(filename).is_file(), f'Missing project file: {filename}')
    print('Python:', sys.executable, sys.version.split()[0], flush=True)
    require(sys.prefix != sys.base_prefix, 'Activate the project .venv first')
    command(sys.executable, '-m', 'pip', 'check')
    for path in sorted(Path('.').glob('*.py')):
        compile(path.read_bytes(), str(path), 'exec')
    print('All root Python files compile successfully', flush=True)
    tracked = command('git', 'ls-files', '--', '.env', 'data/', '.venv/', capture=True)
    require(not tracked, 'Sensitive or generated project files are tracked; inspect git ls-files locally')
    for path in ('.env', 'data/', '.venv/'):
        command('git', 'check-ignore', '-q', path)
    print('Local secrets, data and virtual environment are ignored and not tracked', flush=True)
    command('git', 'status', '--short')
    print('Current commit:', command('git', 'rev-parse', '--short', 'HEAD', capture=True), flush=True)
    compose('config', '--quiet')
    command('df', '-h', '/mnt/c', '/mnt/d')
    print('Environment checks passed', flush=True)


def source_samples():
    print('\n=== Prepared data files ===', flush=True)
    samples = {}
    for size, counts in EXPECTED.items():
        folder = Path('data/processed') / str(size)
        for table, count in zip(TABLES, counts):
            # Deterministic positions distributed throughout the file.
            positions = {0, count // 4, count // 2, 3 * count // 4, count - 1}
            rows = []
            actual = 0
            with (folder / f'{table}.jsonl').open('rb') as file:
                for i, line in enumerate(file):
                    actual += 1
                    if i in positions:
                        row = json.loads(line)
                        require(set(row) == set(FIELDS[table]), f'{folder}/{table}: unexpected sample fields')
                        rows.append(row)
            require(actual == count, f'{folder}/{table}: expected {count}, found {actual}')
            require(len({r[KEYS[table]] for r in rows}) == len(positions), f'{folder}/{table}: sample ID conflict')
            samples[size, table] = rows
        print(f'{size:,}: file counts match {counts}', flush=True)
    return samples


def normalize(value):
    # PostgreSQL uses DATE/TIMESTAMPTZ; document stores use ISO strings.
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    if isinstance(value, date):
        return value.isoformat()
    return value


def compare(table, expected, actual, label):
    key = KEYS[table]
    require(len(actual) == len(expected), f'{label}/{table}: sample count mismatch')
    actual_by_id = {row[key]: row for row in actual}
    require(len(actual_by_id) == len(expected), f'{label}/{table}: duplicate sample IDs')
    for row in expected:
        found = actual_by_id.get(row[key])
        require(found is not None, f'{label}/{table}: missing sample {row[key]}')
        for field in FIELDS[table]:
            require(normalize(found.get(field)) == row[field],
                    f'{label}/{table}: sample {row[key]} differs in {field}')


def postgres(samples):
    with psycopg.connect(host='127.0.0.1', port=5433, dbname='multimodel',
                         user='benchmark', password=os.environ['POSTGRES_PASSWORD'],
                         row_factory=dict_row, autocommit=True) as db:
        db.execute('SET default_transaction_read_only = on')
        print('PostgreSQL:', db.execute('SHOW server_version').fetchone()['server_version'])
        for size, counts in EXPECTED.items():
            schema = f'gdelt_{size}'  # generated from fixed integer sizes
            db.execute(f'SET search_path TO {schema}')
            for table, count in zip(TABLES, counts):
                actual = db.execute(f'SELECT count(*) AS n FROM {schema}.{table}').fetchone()['n']
                require(actual == count, f'{schema}/{table}: count {actual} != {count}')
                source = samples[size, table]
                rows = db.execute(f'SELECT * FROM {schema}.{table} WHERE {KEYS[table]} = ANY(%s)',
                                  ([r[KEYS[table]] for r in source],)).fetchall()
                compare(table, source, rows, f'postgres/{schema}')
            indexes = db.execute('''SELECT t.relname AS tbl, i.relname AS idx,
                    pg_get_indexdef(i.oid) AS definition, x.indisvalid AS valid
                FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
                JOIN pg_class t ON t.oid = x.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = %s''', (schema,)).fetchall()
            expected = {'events_pkey': ('events', 'event_id'), 'articles_pkey': ('articles', 'article_id'),
                        'mentions_pkey': ('mentions', 'mention_id'),
                        'idx_event_filter': ('events', ', '.join(FILTER_FIELDS)),
                        'idx_mention_event': ('mentions', 'event_id'),
                        'idx_mention_article': ('mentions', 'article_id')}
            for name, (table, fields) in expected.items():
                require(any(r['idx'] == name and r['tbl'] == table and r['valid']
                            and f'USING btree ({fields})' in r['definition'] for r in indexes),
                        f'{schema}: missing/invalid or unexpected index {name}')
            print(f'PostgreSQL {size:,}: counts, 15 sampled records and indexes PASS', flush=True)


def arangodb(samples):
    client = ArangoClient(hosts='http://127.0.0.1:8529')
    try:
        password = os.environ['ARANGO_ROOT_PASSWORD']
        print('ArangoDB:', client.db('_system', username='root', password=password).version())
        for size, counts in EXPECTED.items():
            name = f'gdelt_{size}'
            db = client.db(name, username='root', password=password)
            for table, count in zip(TABLES, counts):
                coll = db.collection(table)
                require(coll.count() == count, f'{name}/{table}: count mismatch')
                source = samples[size, table]
                rows = list(db.aql.execute(f'FOR r IN {table} FILTER r._key IN @keys RETURN r',
                            bind_vars={'keys': [str(r[KEYS[table]]) for r in source]}))
                compare(table, source, rows, f'arangodb/{name}')
                for row in rows:
                    require(row['_key'] == str(row[KEYS[table]]), f'{name}/{table}: key mismatch')
                    if table == 'mentions':
                        require(row['_from'] == f"articles/{row['article_id']}" and
                                row['_to'] == f"events/{row['event_id']}", f'{name}: edge endpoint mismatch')
                indexes = coll.indexes()
                require(any(i['type'] == 'primary' and i['fields'] == ['_key'] for i in indexes),
                        f'{name}/{table}: primary index missing')
                if table == 'events':
                    require(any(i['name'] == 'idx_event_filter' and i['type'] == 'persistent'
                                and i['fields'] == FILTER_FIELDS and not i['unique'] and not i['sparse']
                                for i in indexes), f'{name}: composite index mismatch')
                if table == 'mentions':
                    require(any(i['type'] == 'edge' and set(i['fields']) == {'_from', '_to'}
                                for i in indexes), f'{name}: edge index mismatch')
            print(f'ArangoDB {size:,}: counts, 15 sampled records and indexes PASS', flush=True)
    finally:
        client.close()


def surrealdb(samples):
    with Surreal('ws://127.0.0.1:8001') as db:
        db.signin({'username': os.environ['SURREAL_USER'], 'password': os.environ['SURREAL_PASS']})
        def query(q, **params):
            return db.query(q, params).first()
        for size, counts in EXPECTED.items():
            name = f'gdelt_{size}'
            db.use('gdelt', name)
            for table, count in zip(TABLES, counts):
                result = query(f'SELECT count() AS total FROM {table} GROUP ALL;')
                actual = result[0]['total'] if result else 0
                require(actual == count, f'{name}/{table}: count {actual} != {count}')
                source = samples[size, table]
                ids = [RecordID(table, r[KEYS[table]]) for r in source]
                rows = query('SELECT * FROM $ids;', ids=ids)
                compare(table, source, rows, f'surrealdb/{name}')
                for row in rows:
                    require(row['id'] == RecordID(table, row[KEYS[table]]), f'{name}/{table}: record ID mismatch')
                    if table == 'mentions':
                        require(row['in'] == RecordID('articles', row['article_id']) and
                                row['out'] == RecordID('events', row['event_id']), f'{name}: relation endpoint mismatch')
                if table in ('events', 'mentions'):
                    info = query(f'INFO FOR TABLE {table};')['indexes']
                    index = 'idx_event_filter' if table == 'events' else 'idx_mention_event'
                    fields = ', '.join(FILTER_FIELDS) if table == 'events' else 'out'
                    require(index in info and f'FIELDS {fields}' in info[index], f'{name}/{table}: index mismatch')
            print(f'SurrealDB {size:,}: counts, 15 sampled records and indexes PASS', flush=True)


def main():
    file_checks()
    load_dotenv('.env')
    for name in ('ARANGO_ROOT_PASSWORD', 'POSTGRES_PASSWORD', 'SURREAL_USER', 'SURREAL_PASS'):
        require(bool(os.environ.get(name)), f'Missing setting {name}')
    samples = source_samples()
    checks = {'postgres': postgres, 'arangodb': arangodb, 'surrealdb': surrealdb}
    # Start only existing project containers, one at a time for large counts.
    services = set(compose('ps', '-a', '--services', capture=True).splitlines())
    require(set(ENGINES) <= services, 'A project container is missing; no container will be created')
    initial = set(compose('ps', '--status', 'running', '--services', capture=True).splitlines())
    try:
        for engine in ENGINES:
            print(f'\n=== {engine} ===', flush=True)
            compose('stop', *ENGINES)
            compose('start', '--wait', engine)
            checks[engine](samples)
        print('\n=== Original read-query correctness tests (1K) ===', flush=True)
        compose('start', '--wait', *ENGINES)
        for script in READ_TESTS:
            print(f'--- {script} ---', flush=True)
            command(sys.executable, script)
        print('\nPREFLIGHT PASSED: all dataset counts, sampled contents, indexes and existing read tests.', flush=True)
        print('Previously passed write tests were not repeated. This is not an exhaustive content audit or a benchmark.', flush=True)
    finally:
        # Restore original project container running state; never remove anything.
        compose('stop', *ENGINES)
        restore = [e for e in ENGINES if e in initial]
        if restore:
            compose('start', '--wait', *restore)


if __name__ == '__main__':
    main()
