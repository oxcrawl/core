#!/usr/bin/env python3
"""Enable the approved retained KMS/administration trail and the chosen alert destination."""
import json
from ops import aws,role,save
import render


def main():
    artifacts=render.audit_artifacts()
    aws("s3api","create-bucket",payload=artifacts["security-bucket-create.json"])
    for operation,name in [("put-public-access-block","security-bucket-access.json"),("put-bucket-versioning","security-bucket-versioning.json"),("put-bucket-encryption","security-bucket-encryption.json")]:
        aws("s3api",operation,payload=artifacts[name])
    aws("s3api","put-bucket-policy","--bucket",render.SECURITY_BUCKET,"--policy",json.dumps(artifacts["security-bucket-policy.json"]))
    role("oxcrawl-security-trail-logs",artifacts["trail-log-role-trust.json"],artifacts["trail-log-role-policy.json"])
    save("created-trail.json",aws("cloudtrail","create-trail",payload=artifacts["trail-create.json"]))
    aws("cloudtrail","put-event-selectors",payload=artifacts["trail-selectors.json"])
    aws("cloudtrail","start-logging","--name",render.TRAIL)
    for name in ["trail-sign-failure-filter.json","trail-key-change-filter.json"]:
        aws("logs","put-metric-filter",payload=artifacts[name])
    for alarm in artifacts["security-alarm-definitions.json"]:
        aws("cloudwatch","put-metric-alarm",payload=alarm)
    save("trail-status.json",aws("cloudtrail","get-trail-status","--name",render.TRAIL))
    print(json.dumps({"trail":"oxcrawl-security","retained_kms_events":True,"log_validation":True,"notification":render.config.security_email}))


if __name__=="__main__":main()
