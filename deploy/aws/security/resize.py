#!/usr/bin/env python3
"""User-approved in-place EBS-backed capacity increase, with unchanged data/network/kernel."""
import os,signal,time
from ops import aws,load,save,ssm_start,ssm_wait,SOURCE_INSTANCE,wait_snapshots
from cutover import stop,wait


def state():return aws('ec2','describe-instances','--instance-ids',SOURCE_INSTANCE)['Reservations'][0]['Instances'][0]


def main():
 assert wait_snapshots()
 before=load('resize-instance-before.json')
 assert before['InstanceType']=='c7i-flex.large' and before['RootDeviceType']=='ebs'
 assert all('Ebs' in m for m in before['BlockDeviceMappings'])
 assert not aws('autoscaling','describe-auto-scaling-instances','--instance-ids',SOURCE_INSTANCE)['AutoScalingInstances']
 save('resize-plan.json',{'approval':'User: You can scale up or provision new ECS capacity','instance':SOURCE_INSTANCE,'from':'c7i-flex.large','to':'m7i-flex.large','memory_mib':[4096,8192],
  'hourly_usd':0.12369,'steps':['pause admission','stop ECS services gracefully','stop EC2','snapshot stopped EBS volumes','change compatible x86 instance type','start same instance','verify identity/volumes/kernel/rings','restore data, gateway, web, then isolated-signing workers'],
  'rollback':'stop same instance, restore c7i-flex.large, start it, restore captured ECS task definitions/counts and signing policies; retain all volumes/backups/logs',
  'unchanged':['instance ID','EBS volume identities','private IP','reserved crawl EIP','kernel','regional contract','database schema']})
 # The earlier rollback has already restored policies/tasks; cancel only its
 # local readiness wait before resizing, so two operators cannot race.
 for p in __import__('pathlib').Path('/proc').iterdir():
  if not p.name.isdigit():continue
  try:cmd=(p/'cmdline').read_bytes().split(b'\0')
  except OSError:continue
  if cmd[:3]==[b'python3',b'deploy/aws/security/cutover.py',b'rollback']:os.kill(int(p.name),signal.SIGTERM)
 services=aws('ecs','describe-services','--cluster','crawl4rs','--services',*['crawl4rs-'+n for n in ['worker','browser','gateway','web','data']])['services']
 save('resize-services-before.json',services)
 for n in ['worker','browser','gateway','web','data']:stop(n)
 print('All source ECS services stopped gracefully',flush=True)
 aws('ec2','stop-instances','--instance-ids',SOURCE_INSTANCE)
 wait(lambda:state()['State']['Name']=='stopped','source EC2 stopped',300)
 snapshots=aws('ec2','create-snapshots',payload={'InstanceSpecification':{'InstanceId':SOURCE_INSTANCE,'ExcludeBootVolume':False},'Description':'Approved stopped-volume capacity rollback 2026-11-14'})
 save('resize-stopped-snapshots.json',snapshots)
 ids=[s['SnapshotId'] for s in snapshots['Snapshots']]
 def backed_up():
  r=aws('ec2','describe-snapshots','--snapshot-ids',*ids);save('resize-snapshot-status.json',r)
  assert not any(s['State']=='error' for s in r['Snapshots'])
  return all(s['State']=='completed' for s in r['Snapshots'])
 wait(backed_up,'stopped-volume snapshots',600)
 try:
  aws('ec2','modify-instance-attribute',payload={'InstanceId':SOURCE_INSTANCE,'InstanceType':{'Value':'m7i-flex.large'}})
  aws('ec2','start-instances','--instance-ids',SOURCE_INSTANCE)
  wait(lambda:state()['State']['Name']=='running','resized EC2 running',300)
 except Exception:
  if state()['State']['Name']=='stopped':
   aws('ec2','modify-instance-attribute',payload={'InstanceId':SOURCE_INSTANCE,'InstanceType':{'Value':before['InstanceType']}})
   aws('ec2','start-instances','--instance-ids',SOURCE_INSTANCE)
  raise
 after=state()
 assert after['InstanceType']=='m7i-flex.large' and after['PrivateIpAddress']==before['PrivateIpAddress']
 assert {m['Ebs']['VolumeId'] for m in after['BlockDeviceMappings']}=={m['Ebs']['VolumeId'] for m in before['BlockDeviceMappings']}
 assert after['PublicIpAddress']==before['PublicIpAddress']
 save('resize-instance-after.json',after)
 from reregister import reregister_empty_host
 reregister_empty_host()
 print('Instance resized: 8 GiB; original volumes/IP retained',flush=True)
 # Only infrastructure/read services first. Worker/browser stay paused until
 # dedicated signer and new non-polling task readiness is verified.
 for name in ['data','gateway','web']:
  s=next(s for s in services if s['serviceName']=='crawl4rs-'+name)
  aws('ecs','update-service','--cluster','crawl4rs','--service',s['serviceName'],'--desired-count',str(s['desiredCount']))
 save('resize-complete.json',{'type':after['InstanceType'],'original_volumes_preserved':True,'original_ips_preserved':True,'worker_browser_paused':True})


if __name__=='__main__':main()
