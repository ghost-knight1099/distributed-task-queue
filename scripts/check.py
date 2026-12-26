"""Run against a local demo instance. Uses Python 3.10+ standard library."""
import json, time, uuid, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor

URL = 'http://127.0.0.1:18080/api/v1/tasks'

def request(path='', body=None, key=None, expected=200):
    headers = {'Content-Type':'application/json'}
    if key:
        headers['Idempotency-Key'] = key
    req = urllib.request.Request(URL+path, json.dumps(body).encode() if body else None, headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            assert r.status == expected
            return json.load(r)
    except urllib.error.HTTPError as exc:
        if exc.code != expected:
            raise

def submit(kind, payload, key=None):
    return request('', dict(type=kind,payload=payload), key, 202)['id']

def wait(task):
    deadline = time.monotonic()+45
    while time.monotonic()<deadline:
        row = request('/'+task)
        if row['status'] in ('FAILED','SUCCESS'):
            return row
        time.sleep(.15)
    raise TimeoutError(task)

if __name__ == '__main__':
    key = str(uuid.uuid4())
    with ThreadPoolExecutor(4) as pool:
        ids = list(pool.map(lambda _: submit('WORD_COUNT',{'text':'hello from Kafka'},key),range(4)))
    assert len(set(ids)) == 1
    row = wait(ids[0])
    assert row['result']=={'words':3} and row['attempts']==1
    print(row)
    request('',dict(type='WORD_COUNT',payload={'text':'other'}),key,409)
    request('',dict(type='SLEEP',payload={'ms':501}),expected=400)
    request('/'+str(uuid.uuid4()),expected=404)
    request('?size=101',expected=400)
    assert request('?status=SUCCESS&size=1')
    cases = [('permanent','FAILED',1),('transient','SUCCESS',3),('exhaust','FAILED',4)]
    jobs = [submit('TEST_FAILURE',{'mode':mode}) for mode,_,_ in cases]
    for job,(mode,status,count) in zip(jobs,cases):
        row=wait(job)
        print(mode,job,row['status'],row['attempts'])
        assert (row['status'],row['attempts'])==(status,count)

