#!/usr/bin/env python3
"""Deployment boundary tests; no AWS calls or production credentials."""
import copy
import unittest
from render import ACCOUNT, REGION, ROLE, BUCKET, task_for, runtime_policy, bucket_policy

KEY=f"arn:aws:kms:{REGION}:{ACCOUNT}:key/01234567-0123-0123-0123-0123456789ab"
IMAGE=f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/crawl4rs@sha256:"+"a"*64

class RenderTests(unittest.TestCase):
    def task(self):
        return {"family":"crawl4rs-worker","networkMode":"host","taskRoleArn":ROLE,"revision":7,"containerDefinitions":[{"name":name,"image":"old","environment":[{"name":"CRAWL4RS_TIKV_PD","value":"existing-pd:2379"}],"secrets":[{"name":"CRAWL4RS_INTERNAL_TOKEN","valueFrom":"existing-secret"}],"mountPoints":[{"sourceVolume":"worker","containerPath":"/state"}],"linuxParameters":{"capabilities":{"add":["SYS_NICE"]}}} for name in ["admit","fetch-0","fetch-1"]],"volumes":[{"name":"worker","host":{"sourcePath":"/existing/state"}}]}
    def test_preserves_state_and_secrets_and_changes_only_owned_configuration(self):
        before=self.task();original=copy.deepcopy(before);desired=task_for(before,IMAGE,KEY,bytes(32))
        self.assertEqual(before,original);self.assertEqual(desired["volumes"],before["volumes"]);self.assertNotIn("revision",desired)
        for old,new in zip(before["containerDefinitions"],desired["containerDefinitions"]):
            self.assertEqual(old["secrets"],new["secrets"]);self.assertEqual(old["mountPoints"],new["mountPoints"]);self.assertEqual(old["linuxParameters"],new["linuxParameters"])
            env={entry["name"]:entry["value"] for entry in new["environment"]}
            self.assertEqual(env["CRAWL4RS_TIKV_PD"],"existing-pd:2379");self.assertEqual(env["OXCRAWL_IO_POLICY"],"migration");self.assertEqual(env["OXCRAWL_REQUEST_AUDIT_BUCKET"],BUCKET)
            if new["name"]=="admit":self.assertNotIn("OXCRAWL_KMS_KEY_ARN",env)
            else:self.assertEqual(env["OXCRAWL_KMS_KEY_ARN"],KEY);self.assertEqual(env["OXCRAWL_AUDIT_ANCHOR"],"1" if new["name"]=="fetch-0" else "0")
    def test_rejects_cross_service_or_mutable_image_rollouts(self):
        for family in ["crawl4rs-data","crawl4rs-gateway","legacy"]:
            task=self.task();task["family"]=family
            with self.assertRaises(ValueError):task_for(task,IMAGE,KEY,bytes(32))
        with self.assertRaises(ValueError):task_for(self.task(),IMAGE.split('@')[0]+":latest",KEY,bytes(32))
    def test_worker_cannot_export_or_destroy_evidence_keys(self):
        policy=runtime_policy(KEY);actions={action for entry in policy["Statement"] for action in ([entry["Action"]] if isinstance(entry["Action"],str) else entry["Action"])}
        self.assertNotIn("kms:Decrypt",actions);self.assertNotIn("kms:CreateKey",actions);self.assertNotIn("s3:DeleteObject",actions)
        self.assertEqual(policy["Statement"][0]["Resource"],KEY);self.assertEqual(policy["Statement"][0]["Condition"]["StringEquals"]["kms:SigningAlgorithm"],"ED25519_SHA_512")
        self.assertTrue(any(entry["Condition"].get("Null",{}).get("s3:if-none-match")=="true" for entry in bucket_policy()["Statement"] if "Condition" in entry))

if __name__=="__main__":unittest.main()
