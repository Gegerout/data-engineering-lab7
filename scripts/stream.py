import json
from datetime import datetime
from functools import cache

from common import BROKER, ROOT
from confluent_kafka import Consumer, KafkaException
from jsonschema import Draft202012Validator, FormatChecker


@cache
def validator(topic):
    spec = json.loads((ROOT / 'schemas' / (topic+'.json')).read_text())
    Draft202012Validator.check_schema(spec)
    return Draft202012Validator(spec, format_checker=FormatChecker())


def check(topic, row):
    validator(topic).validate(row)
    stamp = row['sent_at' if topic == 'vacancies' else 'answered_at']
    if datetime.fromisoformat(stamp).tzinfo is None:
        raise ValueError('Timestamp without timezone')


def reader(topic, group):
    client = Consumer({'bootstrap.servers': BROKER, 'group.id': group,
                       'auto.offset.reset': 'earliest', 'enable.auto.commit': False,
                       'enable.auto.offset.store': False, 'isolation.level': 'read_committed',
                       'session.timeout.ms': 10000})
    client.subscribe([topic])
    return client


def messages(client):
    while True:
        msg = client.poll(1)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        row = json.loads(msg.value())
        check(msg.topic(), row)
        assert msg.key().decode() == str(row['vacancy_id'])
        yield msg, row
