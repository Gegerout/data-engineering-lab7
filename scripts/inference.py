import json
from urllib.request import Request, urlopen

from common import API, MODEL, dump


def ask(row, chunks, questions):
    body = dump({'name': row['name'], 'description': row['description'],
                 'chunks': chunks, 'questions': questions})
    with urlopen(Request(API, data=body.encode(), headers={'Content-Type': 'application/json'}), timeout=90) as response:
        result = json.load(response)
    assert result['model'] == MODEL
    return result['choices']


def combine(parts):
    labels = {r['work_format'] for r in parts}
    return next(v for v in ('удалённо', 'гибрид', 'офис', 'не указано') if v in labels)
