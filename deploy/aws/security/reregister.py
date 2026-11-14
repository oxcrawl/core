#!/usr/bin/env python3
"""Re-register an empty resized ECS host, retaining its old agent checkpoint."""
from ops import SOURCE_INSTANCE,aws,save,ssm_start,ssm_wait

SCRIPT=r'''set -eu
umask 077
systemctl stop ecs
running=$(docker ps -q)
test -z "$running"
backup=/var/lib/oxcrawl-security-backup/20261114/ecs-agent-before-resize
test ! -e "$backup"
mv /var/lib/ecs/data "$backup"
chmod 700 "$backup"
install -d -m 0700 /var/lib/ecs/data
systemctl reset-failed ecs
systemctl start ecs
sleep 8
systemctl is-active --quiet ecs
printf 'empty ECS registration rebuilt; old checkpoint retained privately\n'
'''


def reregister_empty_host():
 arns=aws('ecs','list-container-instances','--cluster','crawl4rs')['containerInstanceArns']
 rows=aws('ecs','describe-container-instances','--cluster','crawl4rs','--container-instances',*arns)['containerInstances'] if arns else []
 rows=[c for c in rows if c['ec2InstanceId']==SOURCE_INSTANCE]
 assert len(rows)==1,'inspect registrations instead of resetting an ambiguous host'
 c=rows[0];attrs={a['name']:a.get('value') for a in c['attributes']}
 if attrs.get('ecs.instance-type')=='m7i-flex.large' and c['agentConnected']:return
 assert c['runningTasksCount']==c['pendingTasksCount']==0,'never discard checkpoints for live tasks'
 save('resize-ecs-registration-before.json',{'containerInstances':rows})
 save('resized-old-ecs-deregistered.json',aws('ecs','deregister-container-instance',payload={'cluster':'crawl4rs','containerInstance':c['containerInstanceArn'],'force':False}))
 command=ssm_start(SOURCE_INSTANCE,SCRIPT,'resized-ecs-reregister')
 result=ssm_wait(SOURCE_INSTANCE,command,'resized-ecs-reregister',180)
 print(result['StandardOutputContent'].strip(),flush=True)


if __name__=='__main__':reregister_empty_host()
