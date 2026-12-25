"""Check matrix coverage, aggregate calls and print repeatable per-layout evidence."""
from collections import defaultdict
import csv
from pathlib import Path
from statistics import median
from check import N
from layout import ENTRY, MODES


def summarize(path):
    groups = defaultdict(lambda: defaultdict(list))
    with path.open() as f:
        for r in csv.DictReader(f):
            key = (r['body'], int(r['page']), int(r['fill']), r['mode'])
            groups[key][r['phase'],r['task']].append(r)
    assert set(groups) == {(b,p,f,m) for b in ('short','long')
                           for p in (4096,8192,16384) for f in (90,100) for m in MODES}
    for (body, size, fill, mode), tasks in sorted(groups.items()):
        assert mode in MODES and len(tasks) == 11
        out = dict(body=body, page=size, fill=fill, mode=mode)
        for phase in ('before','after'):
            stored = int(tasks[phase,'full'][0]['stored'])
            out[phase+'_B'] = stored
            numeric = 0 if mode == 'row' else 16*N
            data = stored - ENTRY.size*N - numeric
            assert data > 0 and data % size == 0
            expected = {
                'full': size*{'row':1,'split':2,'column':5}[mode],
                'metadata': size*(4 if mode=='column' else 1),
                'sum': {'row':data,'split':16*N,'column':4*N}[mode],
                'filter_sum': {'row':data,'split':16*N,'column':8*N}[mode],
            }
            for task in ('full','metadata','sum','filter_sum'):
                batch = tasks[phase,task]
                assert sorted(int(r['sample']) for r in batch) == list(range(9))
                ops = 512 if task in ('full','metadata') else 1
                assert all(int(r['stored']) == stored and int(r['ops']) == ops for r in batch)
                assert all(int(r['read']) == ops*expected[task] for r in batch)
                assert all(int(r['written']) == 0 for r in batch)
                prefix = phase+'_'+task
                out[prefix+'_read_B'] = int(batch[0]['read'])//int(batch[0]['ops'])
                out[prefix+'_us'] = round(median(int(r['ns'])/int(r['ops']) for r in batch)/1000, 3)
        for task in ('counter','body','delete'):
            batch = tasks['mutate',task]
            rounds = 1 if task == 'delete' else 4
            assert sorted(int(r['sample']) for r in batch) == list(range(rounds))
            assert all(int(r['ops']) == 512 for r in batch)
            for field in ('moves','read','written'):
                out[task+'_'+field] = sum(int(r[field]) for r in batch)
            out[task+'_us'] = round(sum(int(r['ns']) for r in batch)/(512*len(batch)*1000),3)
        assert out['counter_written'] == size*2048
        assert out['body_written'] == size*2048 + (size+12)*out['body_moves']
        assert out['delete_written'] == (size+12)*512
        yield out


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('run without -O')
    out = Path(__file__).resolve().parent/'out'
    rows = list(summarize(out/'disk.csv'))
    with (out/'summary.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print('body page fill mode before_B after_B full_us meta_us sum_us sum_read_B moves body_written')
    for r in rows:
        print(*(r[k] for k in ('body','page','fill','mode','before_B','after_B',
                               'before_full_us','before_metadata_us','before_sum_us',
                               'before_sum_read_B','body_moves','body_written')))
