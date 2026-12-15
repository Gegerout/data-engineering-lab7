import json
from time import perf_counter

from common import ROOT, batch, now, save
from inference import ask, combine

rows = sorted(batch(), key=lambda r: -len(r['description']))[:20]
labels = json.loads((ROOT / 'input/format_check.json').read_text())
assert {str(r['vacancy_id']) for r in rows} == set(labels)
print(now(), 'Warmup, 20 longest descriptions, work_format only')
for chunks in (False, True):
    ask(rows[0], chunks, ['work_format'])
records = []
for i, row in enumerate(rows):
    record = {'vacancy_id': row['vacancy_id'], 'length': len(row['description']),
              'reference': labels[str(row['vacancy_id'])]}
    for chunks in (bool(i % 2), not bool(i % 2)):
        name = 'chunks' if chunks else 'full'
        start = perf_counter()
        parts = ask(row, chunks, ['work_format'])
        record[name] = combine(parts)
        record[name+'_s'] = perf_counter() - start
        record[name+'_parts'] = parts
    records.append(record)
    print(record['vacancy_id'], record['length'], record['full'], record['chunks'],
          round(record['full_s'], 3), round(record['chunks_s'], 3), flush=True)
save('results/longest.json', records)
stats = {'n': len(records), 'changed': sum(r['full'] != r['chunks'] for r in records),
         'over_limit': sum(r['full_parts'][0]['tokens'] > 512 for r in records)}
for name in ('full', 'chunks'):
    stats[name+'_s'] = sum(r[name+'_s'] for r in records)
    stats[name+'_correct'] = sum(r[name] == r['reference'] for r in records)
stats['time_ratio'] = stats['chunks_s']/stats['full_s']
stats['use_chunks'] = stats['chunks_correct'] > stats['full_correct']
save('results/experiment.json', stats)
print(now(), stats)
