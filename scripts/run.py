import os
import signal
import subprocess
import sys
import time
from datetime import datetime

from common import BROKER, DB, GROUP, ROOT, TABLE, batch, catalog, now, save
from confluent_kafka import Consumer, TopicPartition

probe = Consumer({'bootstrap.servers': BROKER, 'group.id': GROUP, 'enable.auto.commit': False})
source = TopicPartition('vacancies', 0)
total = len(batch())
cat = catalog()
samples = []
services = []


def end_offset(topic):
    tp = TopicPartition(topic, 0)
    return probe.get_watermark_offsets(tp, timeout=10)[1]


def start(script, name, **kwargs):
    env = dict(os.environ, TOTAL=str(total), **kwargs)
    with (ROOT / 'logs' / (name+'.txt')).open('w') as log:
        proc = subprocess.Popen([sys.executable, '-u', 'scripts/'+script+'.py'], cwd=ROOT,
                                env=env, stdout=log, stderr=subprocess.STDOUT)
    services.append(proc)
    print(now(), name, 'pid', proc.pid, flush=True)
    return proc


def sample(phase):
    end = end_offset('vacancies')
    offset = max(probe.committed([source], timeout=10)[0].offset, 0)
    count = cat.load_table(TABLE).scan().count() if cat.table_exists(TABLE) else 0
    point = {'time': now(), 'phase': phase, 'end': end, 'offset': offset, 'lag': end-offset,
                 'iceberg': count, 'outstanding': end-count}
    samples.append(point)
    print(point, flush=True)
    save('results/lag.json', samples)
    return point


def describe():
    cmd = ['docker', 'compose', 'exec', '-T', 'kafka', '/opt/kafka/bin/kafka-consumer-groups.sh',
           '--bootstrap-server', 'kafka:9092', '--describe', '--group', GROUP]
    print('$', *cmd, flush=True)
    subprocess.run(cmd, check=True, timeout=35)
    print(flush=True)


def monitor(process, phase):
    deadline = time.monotonic()+1800
    while process.poll() is None:
        if sink.poll() not in (None, 0):
            raise RuntimeError('Sink stopped')
        if time.monotonic() > deadline:
            raise TimeoutError(phase)
        state = sample(phase)
        if phase == 'first' and state['offset'] == 75:
            return
        time.sleep(2)
    if process.returncode or phase == 'first':
        raise RuntimeError(f'{phase} exited {process.returncode}')


if __name__ == '__main__':
    assert total >= 150 and DB.exists()
    assert not cat.table_exists(TABLE), 'Existing answers table, use a clean catalog for a new run'
    assert end_offset('vacancies') == end_offset('answers') == 0, 'Expected two empty topics'
    try:
        sink = start('sink', 'sink')
        first = start('decision', 'decision_1', STOP_AFTER='75')
        producer = start('producer', 'producer')
        assert producer.wait(timeout=120) == 0
        monitor(first, 'first')
        first.send_signal(signal.SIGKILL)
        assert first.wait(timeout=10) == -signal.SIGKILL
        stopped = now()
        t0 = time.monotonic()
        print(stopped, 'SIGKILL', first.pid, 'after committed offset 75', flush=True)
        for sec in (0, 30, 60, 90, 118):
            time.sleep(max(0, sec-(time.monotonic()-t0)))
            assert sample('stopped')['offset'] == 75
            if sec == 30:
                describe()
        time.sleep(max(0, 120-(time.monotonic()-t0)))
        resumed = now()
        second = start('decision', 'decision_2')
        save('results/restart.json', {'killed': stopped, 'restarted': resumed,
             'downtime_s': (datetime.fromisoformat(resumed)-datetime.fromisoformat(stopped)).total_seconds(),
             'first_pid': first.pid, 'second_pid': second.pid})
        monitor(second, 'second')
        assert sink.wait(timeout=120) == 0
        last = sample('finished')
        assert last['offset'] == last['iceberg'] == total and last['lag'] == 0
        describe()
    finally:
        probe.close()
        for process in services:
            if process.poll() is None:
                process.kill()
                process.wait()
