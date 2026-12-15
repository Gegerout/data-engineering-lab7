import csv
import json
from collections import Counter
from datetime import datetime
from time import monotonic

from common import BROKER, MODEL, ROOT, TABLE, batch, catalog, save
from confluent_kafka import Consumer, KafkaError, TopicPartition
from stream import check, validator


def topic_rows(topic):
    client = Consumer({'bootstrap.servers': BROKER, 'group.id': 'lab7-audit',
                       'enable.auto.commit': False, 'enable.partition.eof': True,
                       'isolation.level': 'read_committed'})
    client.assign([TopicPartition(topic, 0, 0)])
    records = []
    try:
        end = monotonic()+60
        while monotonic() < end:
            message = client.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    return records
                raise RuntimeError(message.error())
            record = json.loads(message.value())
            check(topic, record)
            assert message.key().decode() == str(record['vacancy_id'])
            records.append(record)
        raise TimeoutError(topic)
    finally:
        client.close()


def elapsed(start, end):
    return (datetime.fromisoformat(end)-datetime.fromisoformat(start)).total_seconds()


def main():
    source = batch()
    cat = catalog()
    silver = cat.load_table('vacancies.silver').scan(
        selected_fields=('vacancy_id', 'published_at', 'description', 'name')).to_arrow().to_pylist()
    first = {}
    for item in silver:
        key = item['description']
        if key not in first or (item['published_at'], item['vacancy_id']) > (
                first[key]['published_at'], first[key]['vacancy_id']):
            first[key] = item
    expected = sorted(first.values(), key=lambda r: (r['published_at'], r['vacancy_id']), reverse=True)[:150]
    assert [{**r, 'published_at': r['published_at'].isoformat()} for r in expected] == source
    sent, answers = topic_rows('vacancies'), topic_rows('answers')
    ids = [r['vacancy_id'] for r in source]
    assert [r['vacancy_id'] for r in sent] == ids == [r['vacancy_id'] for r in answers]
    assert all(s[k] == v[k] for s, v in zip(source, sent, strict=True) for k in ('description', 'name'))
    table = cat.load_table(TABLE)
    data = table.scan().to_arrow()
    fields = validator('answers').schema['required']
    assert data.column_names == fields
    rows = data.to_pylist()
    for row in rows:
        check('answers', row)
        assert row['model'] == MODEL
    counts = Counter(r['vacancy_id'] for r in rows)
    assert counts == Counter(ids) and max(counts.values()) == 1
    by_id = {r['vacancy_id']: r for r in rows}
    export = [by_id[i] for i in ids]
    assert export == answers
    path = ROOT / 'output/answers.csv'
    with path.open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(export)
    with path.open(newline='') as f:
        assert [{**r, 'vacancy_id': int(r['vacancy_id'])} for r in csv.DictReader(f)] == answers
    lag = json.loads((ROOT / 'results/lag.json').read_text())
    restart = json.loads((ROOT / 'results/restart.json').read_text())
    offsets = []
    active = 0
    for n in (1, 2):
        lines = (ROOT / f'logs/decision_{n}.txt').read_text().splitlines()
        reads = [s.split() for s in lines if ' read ' in s]
        commits = [s.split(maxsplit=3) for s in lines if ' committed ' in s]
        part = [(int(r[2]), int(r[3])) for r in reads]
        assert [int(r[2]) for r in commits] == [offset+1 for offset, _ in part]
        assert [json.loads(r[3]) for r in commits] == answers[len(offsets):len(offsets)+len(part)]
        assert part[0][0] == (n-1)*75
        active += elapsed(reads[0][0], commits[-1][0])
        offsets.extend(part)
    assert offsets == list(enumerate(ids))
    assert restart['downtime_s'] >= 120 and lag[-1]['lag'] == lag[-1]['outstanding'] == 0
    assert {p['offset'] for p in lag if p['phase'] == 'stopped'} == {75}
    end = (ROOT / 'logs/sink.txt').read_text().splitlines()[-1].split()[0]
    wall = elapsed(sent[0]['sent_at'], end)
    stats = {'table': TABLE, 'snapshot': table.current_snapshot().snapshot_id,
             'sent': len(sent), 'answers': len(answers), 'iceberg': len(rows), 'unique': len(counts),
             'missing': len(set(ids)-set(counts)), 'extra': len(set(counts)-set(ids)),
             'duplicates': len(rows)-len(counts), 'fields': fields, 'csv_matches': True,
             'grades': dict(Counter(r['grade'] for r in rows)),
             'formats': dict(Counter(r['work_format'] for r in rows)),
             'active_s': round(active, 3), 'active_per_min': round(60*len(rows)/active, 2),
             'wall_s': wall, 'wall_per_min': round(60*len(rows)/wall, 2),
             'max_lag': max(r['lag'] for r in lag), 'final_lag': lag[-1]['lag'],
             'last_before': offsets[74], 'first_after': offsets[75]}
    save('results/check.json', stats)
    for name, value in stats.items():
        print(name, value)
    print('PASS: Silver selection, both topics, restart, Iceberg and CSV')


if __name__ == '__main__':
    main()
