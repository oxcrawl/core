import argparse,base64,json,pathlib,shlex,sys,time,uuid
parser=argparse.ArgumentParser()
parser.add_argument("--directory", type=pathlib.Path, required=True)
args=parser.parse_args()
source=pathlib.Path(__file__).resolve().parent
sys.path.insert(0,str(source))
from migrate import aws,save,service,stable,wait_until,lock,unlock
from topology import REGISTER_FIELDS
plan=args.directory.resolve()
if not (plan/'backup-complete.json').exists(): raise ValueError('Completed migration backup is required')
metadata=json.loads((plan/'plan.json').read_text())
owner='web-static-bootstrap-'+uuid.uuid4().hex
keys=lock(metadata,owner)
previous=None
changed=False
try:
 current=service('oxcrawl','oxcrawl-web')
 if not stable('oxcrawl','oxcrawl-web'): raise ValueError('Web service is not stable')
 previous=current['taskDefinition']
 task=aws('ecs','describe-task-definition','--task-definition',previous)['taskDefinition']
 save(plan/'web-before-static-service.json',current)
 save(plan/'web-before-static.json',task)
 key=(plan/'web-runtime-key').read_text().strip()
 script=(source/'publish_web_assets.py').read_bytes()
 layers=(plan/'web-base-layers.json').read_bytes()
 image=task['containerDefinitions'][0]['image']
 commands=['set -eu',"printf '%s' '"+base64.b64encode(script).decode()+"' | base64 -d > /usr/local/libexec/oxcrawl/publish_web_assets.py",'chmod 755 /usr/local/libexec/oxcrawl/publish_web_assets.py',"printf '%s' '"+base64.b64encode(layers).decode()+"' | base64 -d > /run/oxcrawl-web-base-layers.json", 'python3 /usr/local/libexec/oxcrawl/publish_web_assets.py --bootstrap --image '+shlex.quote(image)+' --runtime-key '+shlex.quote(key)+' --serial 0 --base-layers /run/oxcrawl-web-base-layers.json']
 route=base64.b64encode((source/'configure_static_routes.py').read_bytes()).decode()
 commands[1:1]=["printf '%s' '"+route+"' | base64 -d > /usr/local/libexec/oxcrawl/configure_static_routes.py", 'python3 /usr/local/libexec/oxcrawl/configure_static_routes.py']
 command=aws('ssm','send-command','--instance-ids',metadata['instance'],'--document-name','AWS-RunShellScript','--parameters',json.dumps({'commands':commands}))['Command']['CommandId']
 while True:
  result=aws('ssm','get-command-invocation','--command-id',command,'--instance-id',metadata['instance'])
  if result['Status'] in ['Pending','InProgress','Delayed']:time.sleep(2);continue
  print(result.get('StandardOutputContent',''),flush=True)
  if result['Status']!='Success':raise RuntimeError(result.get('StandardErrorContent',''))
  break
 desired={k:v for k,v in task.items() if k in REGISTER_FIELDS}
 if any(v['name']=='web-static' for v in desired['volumes']):raise ValueError('Static root already mounted')
 desired['volumes'].append({'name':'web-static','host':{'sourcePath':'/var/lib/oxcrawl-web'}})
 desired['containerDefinitions'][0]['mountPoints'].append({'sourceVolume':'web-static','containerPath':'/usr/share/nginx','readOnly':True})
 save(plan/'web-static-task.json',desired)
 arn=aws('ecs','register-task-definition','--cli-input-json','file://'+str(plan/'web-static-task.json'))['taskDefinition']['taskDefinitionArn']
 changed=True
 aws('ecs','update-service','--cluster','oxcrawl','--service','oxcrawl-web','--task-definition',arn)
 wait_until(lambda:stable('oxcrawl','oxcrawl-web',arn),'read-only static root mounted and web healthy')
 command=aws('ssm','send-command','--instance-ids',metadata['instance'],'--document-name','oxcrawl-publish-web-assets','--parameters',json.dumps({'Image':[image],'RuntimeKey':[key],'Serial':['0']}))['Command']['CommandId']
 while True:
  result=aws('ssm','get-command-invocation','--command-id',command,'--instance-id',metadata['instance'])
  if result['Status'] in ['Pending','InProgress','Delayed']:time.sleep(2);continue
  print(result.get('StandardOutputContent',''),flush=True)
  if result['Status']!='Success':raise RuntimeError(result.get('StandardErrorContent',''))
  break
 save(plan/'web-static-applied.json',{'runtimeTask':arn,'image':image,'runtimeKey':key})
 print('Static publication path enabled; future asset updates do not restart this container.',flush=True)
except Exception:
 if previous and changed:
  aws('ecs','update-service','--cluster','oxcrawl','--service','oxcrawl-web','--task-definition',previous)
 raise
finally:
 unlock(owner,keys)
