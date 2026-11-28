"""Repair only the interrupted ArangoDB 1M mentions import; never overwrite."""
import os
from pathlib import Path

from arango import ArangoClient
from dotenv import load_dotenv
from tqdm import tqdm

from load_scaled_data import arango_record, batches, expected_counts, read_records

FOLDER = Path('data/processed/1000000')
EXPECTED = {'events': 1000000, 'articles': 409663, 'mentions': 2592390}
BATCH_SIZE = 1000


def verify_existing(db, wanted):
    """Return the keys present; stop on any difference from the prepared file."""
    found = set()
    for row in db.aql.execute('''
        FOR m IN mentions
            FILTER m._key IN @keys
            RETURN UNSET(m, '_id', '_rev')
    ''', bind_vars={'keys': list(wanted)}):
        key = row['_key']
        if key not in wanted or row != wanted[key]:
            raise RuntimeError(f'Existing mention differs from source: {key}; no overwrite attempted')
        found.add(key)
    return found


def resume(db, folder=FOLDER, expected=EXPECTED):
    counts = {name: db.collection(name).count() for name in expected}
    print('Starting counts:', counts, flush=True)
    for table in ('events', 'articles'):
        if counts[table] != expected[table]:
            raise RuntimeError(f'{table}: unexpected count; stopping before repair')
    if not 0 <= counts['mentions'] <= expected['mentions']:
        raise RuntimeError('Unexpected mention count; stopping before repair')
    collection = db.collection('mentions')
    preserved = inserted = examined = 0
    with tqdm(total=expected['mentions'], desc='Checking/repairing mentions', unit='rows') as progress:
        for batch in batches(read_records(folder, 'mentions'), BATCH_SIZE):
            docs = [arango_record('mentions', row) for row in batch]
            wanted = {row['_key']: row for row in docs}
            if len(wanted) != len(docs):
                raise RuntimeError('Duplicate mention IDs in prepared batch')
            found = verify_existing(db, wanted)
            missing = {key: doc for key, doc in wanted.items() if key not in found}
            preserved += len(found)
            if missing:
                result = collection.import_bulk(list(missing.values()),
                                                on_duplicate='error', halt_on_error=True)
                if result.get('errors', 0) or result.get('created') != len(missing):
                    raise RuntimeError(f'Import failed: {result}; rerun after diagnosing')
                if verify_existing(db, missing) != set(missing):
                    raise RuntimeError('Inserted mentions did not pass read-back verification')
                inserted += len(missing)
            examined += len(batch)
            progress.update(len(batch))
            progress.set_postfix(preserved=preserved, inserted=inserted)
    final = {name: db.collection(name).count() for name in expected}
    if (examined != expected['mentions'] or final != expected
            or preserved != counts['mentions'] or inserted != expected['mentions'] - counts['mentions']):
        raise RuntimeError(f'Unexpected final verification: {final}, preserved={preserved}, inserted={inserted}')
    print(f'Preserved and checked: {preserved:,}')
    print(f'Newly inserted and checked: {inserted:,}')
    print('Verified counts:', final)


def main():
    if expected_counts(FOLDER) != EXPECTED:
        raise RuntimeError('Prepared dataset counts differ from the known 1M dataset; stopping')
    load_dotenv()
    client = ArangoClient(hosts='http://127.0.0.1:8529')
    try:
        db = client.db('gdelt_1000000', username='root', password=os.environ['ARANGO_ROOT_PASSWORD'])
        resume(db)
    finally:
        client.close()


if __name__ == '__main__':
    main()
