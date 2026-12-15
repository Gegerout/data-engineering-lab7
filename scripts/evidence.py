import json
import sys

from common import ROOT


def read(name):
    return json.loads((ROOT / 'results' / (name+'.json')).read_text())


def log(name):
    return (ROOT / 'logs' / (name+'.txt')).read_text().splitlines()


def main(section):
    if section == 'source':
        print(*log('prepare'), sep='\n')
        print(*log('topics'), sep='\n')
    elif section == 'experiment':
        stats = read('experiment')
        print('Longest:', stats['n'], 'over 512 tokens:', stats['over_limit'])
        print('ID         chars   whole       chunks      reference')
        for r in read('longest'):
            if r['full'] != r['chunks']:
                print(f"{r['vacancy_id']}  {r['length']}    {r['full']:<11} {r['chunks']:<11} {r['reference']}")
        for mode in ('full', 'chunks'):
            print(f"{mode}: {stats[mode+'_correct']}/20, {stats[mode+'_s']:.3f} s")
        print(f"Changed: {stats['changed']}/20, time ratio: {stats['time_ratio']:.3f}")
    elif section == 'restart':
        print(log('decision_1')[-2])
        print(log('decision_1')[-1].split('{')[0].strip())
        for line in log('run'):
            if 'SIGKILL' in line or 'decision_2 pid' in line:
                print(line)
        print('Downtime:', read('restart')['downtime_s'], 's')
        print(log('decision_2')[1])
        print(log('decision_2')[2].split('{')[0].strip())
        print('UTC       phase      end  offset  lag  Iceberg  outstanding')
        lag = read('lag')
        for phase in ('first', 'stopped', 'second', 'finished'):
            rows = [p for p in lag if p['phase'] == phase]
            for i in sorted({0, len(rows)//2, len(rows)-1}):
                p = rows[i]
                print(f"{p['time'][11:19]}  {phase:<9}  {p['end']:3}  {p['offset']:6}  {p['lag']:3}  {p['iceberg']:7}  {p['outstanding']:11}")
    elif section == 'check':
        print(*log('verify'), sep='\n')
    else:
        raise ValueError(section)


if __name__ == '__main__':
    main(sys.argv[1])
