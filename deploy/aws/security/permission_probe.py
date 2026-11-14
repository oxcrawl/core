#!/usr/bin/env python3
"""Positive private-TLS probe and a negative direct-KMS probe, without crawl admission."""
import copy,time,json,datetime
from ops import aws,load,save


def run(definition,label):
 r=aws('ecs','run-task',payload={'cluster':'crawl4rs','taskDefinition':definition,'count':1,'launchType':'EC2','startedBy':'security-permission-probe'})
 assert not r.get('failures') and len(r['tasks'])==1
 arn=r['tasks'][0]['taskArn']
 for _ in range(60):
  t=aws('ecs','describe-tasks','--cluster','crawl4rs','--tasks',arn)['tasks'][0]
  if t['lastStatus']=='STOPPED':save(label+'-task.json',t);return t
  time.sleep(3)
 raise TimeoutError(label)


if __name__=='__main__':
 load('cutover-complete.json')
 remote=load('remote-client-release-definition.json')['taskDefinition']
 positive=run(remote['taskDefinitionArn'],'remote-after-policy')
 assert all(c.get('exitCode')==0 for c in positive['containers'])
 task={k:copy.deepcopy(remote[k]) for k in ['family','taskRoleArn','executionRoleArn','networkMode','containerDefinitions','requiresCompatibilities'] if k in remote}
 task['family']='oxcrawl-direct-sign-denied'
 old=load('worker-task-before.json')['taskDefinition']
 env=next(c['environment'] for c in old['containerDefinitions'] if c['name'].startswith('fetch'))
 c=task['containerDefinitions'][0];c['environment']=copy.deepcopy(env);c['secrets']=[]
 c['environment']=[v for v in c['environment'] if not v['name'].startswith('OXCRAWL_SIGNER_') and v['name']!='OXCRAWL_SIGNING_BROKER_TOKEN']
 c['command']=['probe-signing']
 registered=aws('ecs','register-task-definition',payload=task)
 save('negative-permission-definition.json',registered)
 negative=run(registered['taskDefinition']['taskDefinitionArn'],'direct-sign-denied')
 assert len(negative['containers'])==1 and negative['containers'][0].get('exitCode')==1
 lc=c['logConfiguration']['options'];stream=lc['awslogs-stream-prefix']+'/'+c['name']+'/'+negative['taskArn'].split('/')[-1]
 events=aws('logs','get-log-events','--log-group-name',lc['awslogs-group'],'--log-stream-name',stream)['events']
 messages='\n'.join(e['message'] for e in events)
 save('direct-sign-denied-log.json',events)
 assert messages.strip()=='fetch: KMS signing rejected request', 'must fail at the KMS API, not transport/startup'
 # The application deliberately redacts KMS error bodies. Prove the actual denial
 # from the matching CloudTrail role session instead of guessing from exit code.
 session=negative['taskArn'].split('/')[-1]
 until=time.monotonic()+360
 while time.monotonic()<until:
  result=aws('cloudtrail','lookup-events',payload={'LookupAttributes':[{'AttributeKey':'EventName','AttributeValue':'Sign'}],
   'StartTime':(datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(minutes=20)).isoformat(),'MaxResults':50})
  matching=[json.loads(e['CloudTrailEvent']) for e in result['Events'] if session in e['CloudTrailEvent']]
  denied=[e for e in matching if e.get('errorCode') in ['AccessDenied','AccessDeniedException']]
  if denied:
   save('direct-sign-denied-cloudtrail.json',[{'eventID':e['eventID'],'eventTime':e['eventTime'],'errorCode':e['errorCode'],'sourceIPAddress':e['sourceIPAddress'],'principal':e['userIdentity']['arn']} for e in denied]);break
  time.sleep(15)
 else:raise TimeoutError('denial CloudTrail record not available')
 save('permission-verification.json',{'remote_signing':True,'old_role_direct_sign_denied':True,'private_key_exported':False})
 print('Remote signing succeeds; old worker role direct KMS signing denied')
