import json
import os
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HW6 = Path(os.getenv('LAB6_DIR', ROOT.parent / 'lab_06_spark'))
DB = Path(os.getenv('ICEBERG_DB', HW6 / 'catalog/catalog.db'))
BROKER = '127.0.0.1:19092'
GROUP = 'mobile-decisions'
SINK = 'iceberg-writer'
TABLE = 'vacancies.answers_lab7'
MODEL = 'ai-forever/FRIDA-Decisions'
REVISION = 'e8fc105679af2ab44e4c2e52b65d29db58166083'
BATCH = ROOT / 'input/batch.jsonl'
API = 'http://127.0.0.1:18077'


def now():
    return datetime.now(UTC).isoformat(timespec='milliseconds')


def dump(data):
    return json.dumps(data, ensure_ascii=False)


def save(path, data):
    (ROOT / path).write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n')


def batch():
    return [json.loads(line) for line in BATCH.read_text().splitlines()]


def catalog():
    from pyiceberg.catalog import load_catalog

    if not DB.is_file():
        raise FileNotFoundError(DB)
    env = dict(s.split('=', 1) for s in (HW6 / '.env').read_text().splitlines() if '=' in s)
    return load_catalog('lab6', type='sql', uri=f'sqlite:///{DB.resolve()}',
                        warehouse='s3://lab6-lakehouse/warehouse',
                        **{'s3.endpoint': 'http://127.0.0.1:9020', 's3.region': 'us-east-1',
                           's3.access-key-id': env['RUSTFS_ACCESS_KEY'],
                           's3.secret-access-key': env['RUSTFS_SECRET_KEY']})
