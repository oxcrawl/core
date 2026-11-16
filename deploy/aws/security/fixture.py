#!/usr/bin/env python3
"""Only owned health URLs, fixed tenant, and a marker-gated temporary wire capture."""
import json
import base64
import zlib
import sys
from ops import ROOT,SOURCE_INSTANCE,load,save,ssm_start,ssm_wait

PREFIX=r'''python3 - <<'PYHOST'
import json,subprocess,urllib.request,time
ids=subprocess.check_output(['docker','ps','-q','--filter','label=com.amazonaws.ecs.container-name=admit'],text=True).split();assert len(ids)==1
config=json.loads(subprocess.check_output(['docker','inspect',ids[0]],text=True))[0]['Config']
env=dict(x.split('=',1) for x in config['Env'] if '=' in x)
token=env.get('OXCRAWL_INTERNAL_TOKEN',env.get('CRAWL4RS_INTERNAL_TOKEN'));assert token
def request(path,body=None):
 data=None if body is None else json.dumps(body).encode()
 req=urllib.request.Request('http://127.0.0.1:8081'+path,data=data,headers={'content-type':'application/json','x-internal-token':token})
 with urllib.request.urlopen(req,timeout=10) as response:return json.load(response)
'''


def admit():
    marker=load('fixture-marker.json')['marker']
    script=PREFIX+r'''
rows=[]
for port in [8081,8082,8083,8084]:
 with urllib.request.urlopen(f'http://127.0.0.1:{port}/ready',timeout=5) as response:assert response.status==200
for mode,label in [('http','http-one'),('http','http-two'),('browser','browser-one')]:
 body={'tenant':'security-isolation-canary-20261114','urls':['https://oxcrawl.com/health?security_fixture=MARKER&attempt='+label],
 'config':{'fetch_mode':mode,'cache_mode':'bypass','page_timeout_ms':20000,'word_count_threshold':0,'check_robots_txt':True,'billing':{'reservation':'security-MARKER-'+label,'entrypoint':'fetch','monthly':0,'purchased':0,'bonus':1,'prices':[]}},
 'idempotency_key':'security-isolation-MARKER-'+label,'webhook_url':None}
 result=request('/internal/crawl',body)
 rows.append({'mode':mode,'label':label,'crawl_id':result['crawl_id']})
print(json.dumps({'rows':rows}))
PYHOST
'''.replace('MARKER',marker)
    command=ssm_start(SOURCE_INSTANCE,script,'owned-fixture-admit')
    result=ssm_wait(SOURCE_INSTANCE,command,'owned-fixture-admit',90)
    rows=json.loads(result['StandardOutputContent'])['rows'];save('owned-fixture-rows.json',rows)
    print(json.dumps({'owned_crawls':len(rows)}))


def collect():
    rows=load('owned-fixture-rows.json')
    marker=load('fixture-marker.json')['marker']
    script=PREFIX+'\nrows='+repr(rows)+'\nmarker='+repr(marker)+r'''
out=[]
for row in rows:
 path='/internal/crawls/'+row['crawl_id']
 out.append({**row,'status':request(path),'pages':request(path+'/pages'),'events':request(path+'/events')})
web=subprocess.check_output(['docker','ps','-q','--filter','label=com.amazonaws.ecs.container-name=web'],text=True).split();assert len(web)==1
raw=subprocess.check_output(['docker','exec',web[0],'cat','/var/log/nginx/core-security-fixture.log'],text=True)
wire=[row for line in raw.splitlines() if line for row in [json.loads(line)] if 'security_fixture='+marker in row.get('uri','')]
assert len(wire)<=32
import base64,zlib
encoded=base64.b64encode(zlib.compress(json.dumps({'jobs':out,'wire':wire}).encode())).decode()
assert len(encoded)<=20000, 'owned fixture exceeds bounded SSM capture'
print(encoded)
PYHOST
'''
    c=ssm_start(SOURCE_INSTANCE,script,'owned-fixture-collect')
    r=ssm_wait(SOURCE_INSTANCE,c,'owned-fixture-collect',60)
    decoder=zlib.decompressobj()
    raw=decoder.decompress(base64.b64decode(r['StandardOutputContent'].strip(),validate=True),1048577)
    assert len(raw)<=1048576 and decoder.eof
    evidence=json.loads(raw);save('owned-fixture-collected.json',evidence)
    print(json.dumps({'jobs':[{'mode':x['mode'],'crawl_id':x['crawl_id'],'state':x['status'].get('header',{}).get('status')} for x in evidence['jobs']],'wire_requests':len(evidence['wire'])}))


if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in {'admit','collect'}:raise SystemExit('admit or collect required')
    admit() if sys.argv[1]=='admit' else collect()
