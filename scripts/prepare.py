import hashlib

from common import BATCH, catalog, dump, save

silver = catalog().load_table('vacancies.silver')
source = silver.scan(selected_fields=('vacancy_id', 'published_at', 'name', 'description')).to_arrow()
rows = sorted(source.to_pylist(), key=lambda r: (r['published_at'], r['vacancy_id']), reverse=True)
seen = set()
selected = []
for row in rows:
    if row['description'] not in seen:
        seen.add(row['description'])
        row['published_at'] = row['published_at'].isoformat()
        selected.append(row)
chosen = selected[:150]
assert len({r['vacancy_id'] for r in chosen}) == 150
BATCH.parent.mkdir(exist_ok=True)
BATCH.write_text(''.join(dump(r) + '\n' for r in chosen))
index = [{**{k: r[k] for k in ('published_at', 'vacancy_id')}, 'characters': len(r['description']),
          'description_sha256': hashlib.sha256(r['description'].encode()).hexdigest()} for r in chosen]
save('input/index.json', index)
print('Silver snapshot', silver.current_snapshot().snapshot_id)
print('Rows', len(rows), 'unique descriptions', len(seen), 'duplicates removed', len(rows)-len(seen))
print('Selected', len(chosen), 'unique ids', len({r['vacancy_id'] for r in chosen}))
for i in (0, 1, 148, 149):
    print(i+1, chosen[i]['published_at'], chosen[i]['vacancy_id'])
print('Longest description', max(r['characters'] for r in index), 'characters')
