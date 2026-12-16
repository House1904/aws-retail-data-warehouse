"""No AWS writes. Run from repository root with PyArrow installed."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from infrastructure.build_etl import bundle


def run(root):
    module = {'__name__':'test_job'}
    exec(bundle(), module)
    refs = json.loads((ROOT/'tests/batch-reference.json').read_text())['batches']
    for ref in refs:
        batch = ref['batch']
        writes = {}
        def put(zone, key, data):
            writes[key] = zone
        result = module['process'](batch, 'local', 'probe',
            lambda key, version: (root/'raw'/key).read_bytes(), put)
        assert result['rows'] == ref['rows']
        assert sorted(result['errors']) == sorted(ref['errors'])
        assert set(writes.values()) == ({'quarantine'} if ref['errors'] else {'validated'})
        assert len(writes) == len(result['files']) + 1
        print(batch, result['state'], result['rows'], len(result['files']), 'parquet', len(result['errors']), 'errors')
    print('ETL_LOCAL_OK')


if __name__ == '__main__':
    run(Path(sys.argv[1]) if len(sys.argv)>1 else ROOT/'data/demo')
