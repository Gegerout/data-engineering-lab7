import json

from common import BROKER, ROOT
from confluent_kafka.admin import AdminClient, NewTopic

admin = AdminClient({'bootstrap.servers': BROKER})
for topic in ('vacancies', 'answers'):
    if topic not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=20)
    info = admin.list_topics(topic=topic, timeout=10).topics[topic]
    assert not info.error and len(info.partitions) == 1
    schema = json.loads((ROOT / 'schemas' / (topic + '.json')).read_text())
    print(topic, 'partitions=1', 'replicas=', info.partitions[0].replicas, 'fields=', schema['required'])
