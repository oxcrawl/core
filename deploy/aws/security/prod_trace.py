#!/usr/bin/env python3
"""Bounded operator syscall fixture on signer ring threads; excludes upstream clients/daemon."""
from ops import load,ssm_start,ssm_wait

SCRIPT=r'''set -euo pipefail
umask 077
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y --no-install-recommends strace >/dev/null
python3 - <<'PYHOST'
import base64,json,pathlib,re,secrets,subprocess,time,urllib.request
ids=subprocess.check_output(['docker','ps','-q','--filter','label=com.amazonaws.ecs.container-name=signer'],text=True).split();assert len(ids)==1
info=json.loads(subprocess.check_output(['docker','inspect',ids[0]],text=True))[0]
env=dict(s.split('=',1) for s in info['Config']['Env'] if '=' in s)
init_pid=info['State']['Pid']
candidates=[init_pid]+[int(n) for n in pathlib.Path(f'/proc/{init_pid}/task/{init_pid}/children').read_text().split()]
tids=[]
for pid in candidates:
 selected=[int(p.name) for p in pathlib.Path(f'/proc/{pid}/task').iterdir() if p.joinpath('comm').read_text().strip().startswith(('signer-ring','crawl4rs-uring-'))]
 if len(selected)==9:tids=selected;break
assert len(tids)==9
directory=pathlib.Path('/var/lib/oxcrawl-security-validation')/('trace-'+secrets.token_hex(8));directory.mkdir(mode=0o700,parents=True)
command=['timeout','10','strace','-yy','-e','trace=io_uring_enter,connect,accept,accept4,read,readv,write,writev,sendto,sendmsg,sendmmsg,recvfrom,recvmsg,recvmmsg,pread64,pwrite64']
with (directory/'trace-driver.log').open('w') as log:
 traces=[subprocess.Popen(command+['-p',str(tid),'-o',str(directory/('ring-trace.'+str(tid)))],stdout=log,stderr=log) for tid in tids]
 time.sleep(1)
 challenge=b'oxcrawl-key-probe-v1'+bytes([0])+secrets.token_bytes(32)
 payload=json.dumps({'signature_base':base64.b64encode(challenge).decode(),'lease':None}).encode()
 req=urllib.request.Request('http://127.0.0.1:8090/v1/probe',data=payload,headers={'content-type':'application/json','authorization':'Bearer '+env['OXCRAWL_SIGNING_BROKER_TOKEN'],'oxcrawl-signing-key':env['OXCRAWL_KMS_KEY_ARN']})
 with urllib.request.urlopen(req,timeout=6) as response:assert len(response.read())==64
 for trace in traces:trace.wait(timeout=15)
assert all(trace.returncode in [0,124] for trace in traces)
files=list(directory.glob('ring-trace.*'));assert len(files)==9
enters=0
for path in files:
 text=path.read_text();enters+=text.count('io_uring_enter(')
 for line in text.splitlines():
  if re.match(r'write\(\d+<\{eventfd-',line):continue
  if re.match(r'(connect|accept4?|readv?|writev?|sendto|sendmsg|sendmmsg|recvfrom|recvmsg|recvmmsg|pread64|pwrite64)\(',line):
   raise RuntimeError('non-ring owned payload syscall; inspect private trace, never print credential buffers')
assert enters>0
print(json.dumps({'scope':'owned signer ingress and KMS ring threads only','ring_threads':len(tids),'ring_enter_calls':enters,'kms_probe_signature_bytes':64,'non_ring_payload_calls':0,'third_party_io_certified':False}))
PYHOST
'''


if __name__=='__main__':
    instance=load('signer-instance.json')['Instances'][0]['InstanceId']
    c=ssm_start(instance,SCRIPT,'production-ring-trace')
    r=ssm_wait(instance,c,'production-ring-trace',90)
    print(r['StandardOutputContent'].strip())
