import os

import pyarrow as pa
from common import SINK, TABLE, catalog, now
from stream import messages, reader

cat = catalog()
schema = pa.schema([('vacancy_id', pa.int64()), ('grade', pa.string()), ('work_format', pa.string()),
                    ('model', pa.string()), ('answered_at', pa.string())])
table = cat.create_table_if_not_exists(TABLE, schema=schema)
seen = {r['vacancy_id'] for r in table.scan(selected_fields=('vacancy_id',)).to_arrow().to_pylist()}
total = int(os.environ['TOTAL'])
pending = {}
consumer = reader('answers', SINK)
try:
    for msg, row in messages(consumer):
        key = row['vacancy_id']
        if key not in seen:
            pending[key] = row
        if len(pending) >= 5 or len(seen)+len(pending) == total:
            if pending:
                table.append(pa.Table.from_pylist(list(pending.values()), schema=schema))
                seen.update(pending)
                pending.clear()
            consumer.commit(message=msg, asynchronous=False)
            print(now(), 'iceberg', len(seen), 'last_id', key, 'snapshot', table.current_snapshot().snapshot_id, flush=True)
        if len(seen) == total:
            break
finally:
    consumer.close()
