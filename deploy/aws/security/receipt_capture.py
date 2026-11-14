#!/usr/bin/env python3
"""Capture only the explicitly owned wire fixture and its public verification receipts."""
import json,os,re,time,urllib.request
from ops import ROOT,load,save


def get(path):
 request=urllib.request.Request('https://oxcrawl.com'+path,headers={'User-Agent':'Mozilla/5.0'})
 with urllib.request.urlopen(request,timeout=15) as response:return json.load(response)


if __name__=='__main__':
 evidence=load('owned-fixture-collected.json')
 wire=[r for r in evidence['wire'] if r.get('signature')]
 assert len(wire)>=3
 root=ROOT/'offline-fixture';root.mkdir(mode=0o700,exist_ok=True)
 def write(name,value,raw=False):
  fd=os.open(root/name,os.O_CREAT|os.O_TRUNC|os.O_WRONLY,0o600)
  with os.fdopen(fd,'w') as f:f.write(value if raw else json.dumps(value))
 write('keys.json',get('/.well-known/oxcrawl-signing-keys.json'))
 write('wire.jsonl',''.join(json.dumps(r)+'\n' for r in wire),True)
 pending={r['oxcrawl-request-id']:int(re.search(r';created=(\d+)',r['signature-input']).group(1)) for r in wire}
 end=time.monotonic()+600
 while pending and time.monotonic()<end:
  for identity,created in list(pending.items()):
   receipt=get('/crawler-auth/proof/'+identity+'?created='+str(created))
   write('receipt-'+identity+'.json',receipt)
   if receipt.get('state')=='timestamp_verified':del pending[identity]
  print(json.dumps({'timestamp_receipts_complete':len(wire)-len(pending),'remaining':len(pending)}),flush=True)
  if pending:time.sleep(15)
 assert not pending,'independent timestamp receipts incomplete'
 save('receipt-capture-complete.json',{'receipts':len(wire),'capture':str(root)})
