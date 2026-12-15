import json
import os
import signal

from common import BROKER, GROUP, MODEL, ROOT, dump, now
from confluent_kafka import Producer, TopicPartition
from inference import ask, combine
from stream import check, messages, reader

use_chunks = json.loads((ROOT / 'results/experiment.json').read_text())['use_chunks']
writer = Producer({'bootstrap.servers': BROKER, 'transactional.id': 'mobile-frida-tx',
                   'transaction.timeout.ms': 60000})
writer.init_transactions(60)
consumer = reader('vacancies', GROUP)
print(now(), 'start pid', os.getpid(), GROUP, 'chunks', use_chunks, flush=True)
try:
    for msg, row in messages(consumer):
        print(now(), 'read', msg.offset(), row['vacancy_id'], flush=True)
        if use_chunks:
            grade = ask(row, False, ['grade'])[0]['grade']
            work = combine(ask(row, True, ['work_format']))
        else:
            result = ask(row, False, ['grade', 'work_format'])[0]
            grade, work = result['grade'], result['work_format']
        answer = {'vacancy_id': row['vacancy_id'], 'grade': grade, 'work_format': work,
                      'model': MODEL, 'answered_at': now()}
        check('answers', answer)
        writer.begin_transaction()
        writer.produce('answers', key=msg.key(), value=dump(answer))
        offset = TopicPartition(msg.topic(), msg.partition(), msg.offset()+1)
        writer.send_offsets_to_transaction([offset], consumer.consumer_group_metadata(), 30)
        writer.commit_transaction(30)
        print(now(), 'committed', offset.offset, dump(answer), flush=True)
        if os.getenv('STOP_AFTER') == str(offset.offset):
            os.kill(os.getpid(), signal.SIGSTOP)
        if offset.offset == int(os.environ['TOTAL']):
            break
finally:
    consumer.close()
