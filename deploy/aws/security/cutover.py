#!/usr/bin/env python3
"""Approved bounded replacement with policy-first rollback; no state/schema migration."""
import json
import sys
import time
from ops import ROOT,aws,load,save,wait_snapshots
import render


def service(name):return aws("ecs","describe-services","--cluster","crawl4rs","--services","crawl4rs-"+name)["services"][0]


def wait(check,label,seconds=300):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        if check():return
        time.sleep(3)
    raise TimeoutError(label)


def stop(name):
    aws("ecs","update-service","--cluster","crawl4rs","--service","crawl4rs-"+name,"--desired-count","0")
    def stopped():
        s=service(name)
        return s['runningCount']==s['pendingCount']==0 and not aws('ecs','list-tasks','--cluster','crawl4rs','--service-name','crawl4rs-'+name,'--desired-status','RUNNING')['taskArns']
    wait(stopped,"fully stopped "+name)


def healthy(name,definition):
    s=service(name)
    if s['taskDefinition']!=definition or s['runningCount']!=1 or s['pendingCount']!=0:return False
    arns=aws('ecs','list-tasks','--cluster','crawl4rs','--service-name','crawl4rs-'+name)['taskArns']
    if len(arns)!=1:return False
    tasks=aws('ecs','describe-tasks','--cluster','crawl4rs','--tasks',*arns)['tasks']
    return all(t.get('healthStatus')=='HEALTHY' and t['lastStatus']=='RUNNING' for t in tasks)


def policies(restore=False):
    key=json.loads(load('key-policy-before.json')['Policy']) if restore else load('candidate-kms-key-policy.json')
    worker=load('worker-sign-policy-before.json')['PolicyDocument'] if restore else load('candidate-worker-evidence-policy.json')
    bucket=json.loads(load('bucket-policy-before.json')['Policy']) if restore else load('candidate-audit-bucket-policy.json')
    # Recovery administration remains available in both key policies. Never disable/delete the key.
    aws('kms','put-key-policy','--key-id',render.KEY,'--policy-name','default','--policy',json.dumps(key))
    aws('iam','put-role-policy','--role-name','oxcrawl-worker-regional-s3','--policy-name','SignedRequestEvidenceV1','--policy-document',json.dumps(worker))
    aws('s3api','put-bucket-policy','--bucket',render.BUCKET,'--policy',json.dumps(bucket))
    if not restore:
        aws('iam','put-role-policy','--role-name','crawl4rs-gha-deploy','--policy-name','DenySigningAdministrationV1','--policy-document',json.dumps(load('candidate-deploy-role-deny-signer.json')))


def rollback():
    for name in ['worker','browser']:stop(name)
    policies(restore=True)
    for name in ['worker','browser']:
        old=load(name+'-service-before.json')
        aws('ecs','update-service',payload={'cluster':'crawl4rs','service':'crawl4rs-'+name,'taskDefinition':old['taskDefinition'],'desiredCount':old['desiredCount'],'deploymentConfiguration':old['deploymentConfiguration']})
    for name in ['worker','browser']:wait(lambda n=name:healthy(n,load(n+'-service-before.json')['taskDefinition']),"rollback "+name)
    save('rollback-complete.json',{'restored':{'worker':service('worker')['taskDefinition'],'browser':service('browser')['taskDefinition']}})


def apply():
    if not wait_snapshots():raise RuntimeError('backups incomplete')
    signer=aws('ecs','describe-services','--cluster','oxcrawl-signing','--services','oxcrawl-request-signer')['services'][0]
    expected=load('signer-release-registered.json')['taskDefinition']['taskDefinitionArn']
    if signer['taskDefinition']!=expected or signer['runningCount']!=1 or signer['pendingCount']!=0 or signer['deployments'][0]['rolloutState']!='COMPLETED':raise RuntimeError('final signer not stable')
    if not (ROOT/'production-ring-trace-result.json').exists() or load('production-ring-trace-result.json')['Status']!='Success':raise RuntimeError('production syscall verification missing')
    for name,args,field in [
        ('key-policy-before.json',['kms','get-key-policy','--key-id',render.KEY,'--policy-name','default'],'Policy'),
        ('worker-sign-policy-before.json',['iam','get-role-policy','--role-name','oxcrawl-worker-regional-s3','--policy-name','SignedRequestEvidenceV1'],'PolicyDocument'),
        ('bucket-policy-before.json',['s3api','get-bucket-policy','--bucket',render.BUCKET],'Policy')]:
        current=aws(*args)[field];before=load(name)[field]
        if isinstance(current,str):current=json.loads(current)
        if isinstance(before,str):before=json.loads(before)
        if current!=before:raise RuntimeError('policy drift: '+name)
    image=load('deployment-parameters.json')['worker_image']
    probes=load('production-preflight.json')
    if not all(probes[p].get('exit_code')==0 and probes[p].get('image')==image for p in ['probe-io','probe-signing-io','probe-signing']):raise RuntimeError('mandatory final-image probes missing')
    client=load('remote-client-canary-state.json')
    if client['lastStatus']!='STOPPED' or any(c.get('exitCode')!=0 for c in client['containers']):raise RuntimeError('private TLS client probe failed')
    for name in ['worker','browser','web','gateway','data']:
        if service(name)['taskDefinition']!=load(name+'-service-before.json')['taskDefinition']:raise RuntimeError('production baseline drift: '+name)
    # Gate must already be active and nginx validation successful.
    if load('admission-pause-result.json')['Status']!='Success':raise RuntimeError('public admission gate not verified')
    registered={}
    for name in ['worker','browser']:
        r=aws('ecs','register-task-definition',payload=load('candidate-'+name+'-task.json'))
        save(name+'-final-registered.json',r);registered[name]=r['taskDefinition']['taskDefinitionArn']
    try:
        for name in ['worker','browser']:stop(name)
        for name in ['worker','browser']:
            old=load(name+'-service-before.json')
            aws('ecs','update-service',payload={'cluster':'crawl4rs','service':'crawl4rs-'+name,'taskDefinition':registered[name],'desiredCount':1,'deploymentConfiguration':old['deploymentConfiguration']})
        for name in ['worker','browser']:wait(lambda n=name:healthy(n,registered[n]),'new '+name)
        policies()
        # Read back the actual policies, not only successful API status codes.
        save('key-policy-after.json',aws('kms','get-key-policy','--key-id',render.KEY,'--policy-name','default'))
        save('worker-policy-after.json',aws('iam','get-role-policy','--role-name','oxcrawl-worker-regional-s3','--policy-name','SignedRequestEvidenceV1'))
        save('bucket-policy-after.json',aws('s3api','get-bucket-policy','--bucket',render.BUCKET))
        save('cutover-complete.json',{'worker':registered['worker'],'browser':registered['browser'],'admission_paused':True,'key_unchanged':render.KEY,'owned_io_debt_retained':60})
        print(json.dumps({'worker':registered['worker'],'browser':registered['browser'],'broker_only_signing':True,'admission_paused_for_final_fixture':True}))
    except Exception:
        rollback()
        raise


if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in {'apply','rollback'}:raise SystemExit('apply or rollback required')
    apply() if sys.argv[1]=='apply' else rollback()
