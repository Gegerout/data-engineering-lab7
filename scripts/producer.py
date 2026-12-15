from common import BROKER, batch, dump, now
from confluent_kafka import Producer
from stream import check

producer = Producer({'bootstrap.servers': BROKER, 'enable.idempotence': True, 'acks': 'all'})
rows = batch()
acks = []


def delivered(error, msg):
    if error:
        raise RuntimeError(error)
    acks.append(msg.offset())
    print(now(), 'sent', msg.key().decode(), 'offset', msg.offset(), flush=True)


for row in rows:
    payload = {k: row[k] for k in ('vacancy_id', 'name', 'description')}
    payload['sent_at'] = now()
    check('vacancies', payload)
    producer.produce('vacancies', key=str(row['vacancy_id']), value=dump(payload), on_delivery=delivered)
    producer.poll(0)
assert producer.flush(60) == 0
assert acks == list(range(len(rows)))
print('Acknowledged', len(acks))
