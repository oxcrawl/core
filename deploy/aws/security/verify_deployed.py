#!/usr/bin/env python3
"""Read back actual deployed boundaries; never equate this fixture with fleet capacity."""
import base64,json
from cryptography.hazmat.primitives import serialization
from ops import aws,load,save,SOURCE_INSTANCE
import render


def main():
 changed=load('cutover-complete.json')
 expected={n:changed[n] if n in ['worker','browser'] else load(n+'-service-before.json')['taskDefinition'] for n in ['worker','browser','gateway','web','data']}
 report={'migration_owned_findings':60,'strict_compliant':False,'fleet_capacity_verified':False}
 for cluster,names in [('crawl4rs',['crawl4rs-'+n for n in expected]),('oxcrawl-signing',['oxcrawl-request-signer'])]:
  services=aws('ecs','describe-services','--cluster',cluster,'--services',*names)['services']
  assert len(services)==len(names)
  save('final-'+cluster+'-services.json',services)
  for s in services:
   definition=load('signer-release-registered.json')['taskDefinition']['taskDefinitionArn'] if cluster=='oxcrawl-signing' else expected[s['serviceName'].removeprefix('crawl4rs-')]
   assert s['taskDefinition']==definition and s['runningCount']==s['desiredCount']==1 and s['pendingCount']==0
   assert s['deployments'][0]['rolloutState']=='COMPLETED' and not s.get('enableExecuteCommand')
   arns=aws('ecs','list-tasks','--cluster',cluster,'--service-name',s['serviceName'])['taskArns'];assert len(arns)==1
   task=aws('ecs','describe-tasks','--cluster',cluster,'--tasks',*arns)['tasks'][0]
   assert task['lastStatus']=='RUNNING' and task['healthStatus']=='HEALTHY' and task['taskDefinitionArn']==definition
   save('final-'+s['serviceName']+'-task.json',task)
   if s['serviceName'] in ['crawl4rs-worker','crawl4rs-browser','oxcrawl-request-signer']:
    wanted=load('candidate-'+('signer' if cluster=='oxcrawl-signing' else s['serviceName'].removeprefix('crawl4rs-'))+'-task.json')
    byname={c['name']:c for c in wanted['containerDefinitions']}
    for c in task['containers']:assert c.get('imageDigest')==byname[c['name']]['image'].split('@')[1]
   report[s['serviceName']]=definition
 for n,args,field in [
  ('kms-key-policy',['kms','get-key-policy','--key-id',render.KEY,'--policy-name','default'],'Policy'),
  ('worker-evidence-policy',['iam','get-role-policy','--role-name','oxcrawl-worker-regional-s3','--policy-name','SignedRequestEvidenceV1'],'PolicyDocument'),
  ('audit-bucket-policy',['s3api','get-bucket-policy','--bucket',render.BUCKET],'Policy'),
  ('deploy-role-deny-signer',['iam','get-role-policy','--role-name','crawl4rs-gha-deploy','--policy-name','DenySigningAdministrationV1'],'PolicyDocument')]:
  current=aws(*args)[field]
  if isinstance(current,str):current=json.loads(current)
  assert current==load('candidate-'+n+'.json'),n+' drift'
 metadata=aws('kms','describe-key','--key-id',render.KEY)['KeyMetadata']
 assert metadata['KeyState']=='Enabled' and metadata['Origin']=='AWS_KMS' and metadata['KeySpec']=='ECC_NIST_EDWARDS25519' and not metadata['MultiRegion']
 assert not aws('kms','list-grants','--key-id',render.KEY)['Grants']
 public=aws('kms','get-public-key','--key-id',render.KEY)
 raw=serialization.load_der_public_key(base64.b64decode(public['PublicKey'])).public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
 old=next(c for c in load('worker-task-before.json')['taskDefinition']['containerDefinitions'] if c['name']=='fetch-0')
 env={e['name']:e['value'] for e in old['environment']}
 assert raw==base64.b64decode(env['OXCRAWL_KMS_PUBLIC_KEY'])
 report['public_key_unchanged']=True
 source=aws('ec2','describe-instances','--instance-ids',SOURCE_INSTANCE)['Reservations'][0]['Instances'][0]
 before=load('resize-instance-before.json')
 assert source['InstanceType']=='m7i-flex.large' and source['PrivateIpAddress']==before['PrivateIpAddress'] and source['PublicIpAddress']==before['PublicIpAddress']
 assert {x['Ebs']['VolumeId'] for x in source['BlockDeviceMappings']}=={x['Ebs']['VolumeId'] for x in before['BlockDeviceMappings']}
 report['source_memory_gib']=8
 ids=[x['SnapshotId'] for n in ['snapshots.json','resize-stopped-snapshots.json'] for x in load(n)['Snapshots']]
 snapshots=aws('ec2','describe-snapshots','--snapshot-ids',*ids);assert len(snapshots['Snapshots'])==8 and all(s['State']=='completed' for s in snapshots['Snapshots']);save('final-snapshots.json',snapshots)
 report['completed_ebs_snapshots']=8
 trail=aws('cloudtrail','get-trail-status','--name','oxcrawl-security');assert trail['IsLogging'] and not trail.get('LatestDeliveryError');save('final-trail-status.json',trail)
 subscription=aws('sns','get-subscription-attributes','--subscription-arn',load('security-alert-subscription.json')['SubscriptionArn'])['Attributes']
 assert subscription.get('PendingConfirmation')=='false' and subscription['Endpoint']=='security@example.com'
 report['email_confirmed']=True
 for n in ['worker','browser']:
  task=load('candidate-'+n+'-task.json')
  for c in task['containerDefinitions']:
   if c['name']=='admit':continue
   e={x['name']:x['value'] for x in c['environment']}
   assert not any(k.startswith('OXCRAWL_KMS_') for k in e)
   assert e['CRAWL4RS_SQPOLL']==e['CRAWL4RS_KTLS']=='0'
 for p in load('resized-source-probes.json').values():assert p['exit_code']==0
 assert load('production-ring-trace-result.json')['Status']=='Success'
 assert load('permission-verification.json')['old_role_direct_sign_denied']
 fixture=load('owned-fixture-collected.json');assert len(fixture['wire'])==3
 for j in fixture['jobs']:
  assert j['status']['header']['status']=='done' and len(j['pages']['pages'])==1
  assert j['pages']['pages'][0]['body']['card']['status_code']==200
 report['owned_successful_crawls']=3
 save('deployed-boundaries-verified.json',report)
 print(json.dumps(report))


if __name__=='__main__':main()
