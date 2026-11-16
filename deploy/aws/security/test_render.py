import base64
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import render
import prepare_seccomp
from gate_template import pause_template


class SecurityRenderTests(unittest.TestCase):
    def test_admission_pause_only_changes_reviewed_servers_and_restores_from_original(self):
        original=('server {\n    server_name oxcrawl.com;\n    location = /health { return 200; }\n}\n'*2+
                  'server {\n    server_name crawl4rs.ffgan.com;\n    location = /health { return 200; }\n}\n'*2).encode()
        paused=pause_template(original)
        self.assertEqual(paused.count(b'if ($core_security_pause) { return 503; }'),4)
        import re
        pattern=re.search(r"~([^ ]+) 1;",paused.decode()).group(1)
        for route in ["/api/v1/pages","/api/v1/pages/stream","/api/v1/fetch","/api/v1/batch","/api/mcp"]:
            self.assertIsNotNone(re.search(pattern,"POST:"+route),route)
            self.assertIsNone(re.search(pattern,"GET:"+route),route)
        self.assertEqual(paused.count(b'location = /health { return 200; }'),4)
        self.assertNotIn(b'\\n',paused)
        with self.assertRaises(ValueError):pause_template(paused)
        with self.assertRaises(ValueError):pause_template(b'server { server_name unrelated; }')
    def test_seccomp_only_adds_the_three_required_ring_syscalls(self):
        baseline={"defaultAction":"SCMP_ACT_ERRNO","defaultErrnoRet":38,"architectures":["SCMP_ARCH_X86_64"],
            "syscalls":[{"names":["read","write"],"action":"SCMP_ACT_ALLOW"},
                {"names":["ptrace","io_uring_setup"],"action":"SCMP_ACT_ERRNO","errnoRet":1}]}
        result=prepare_seccomp.prepare(baseline)
        self.assertEqual(result["defaultAction"],baseline["defaultAction"])
        self.assertEqual(result["syscalls"][:2],[baseline["syscalls"][0],{"names":["ptrace"],"action":"SCMP_ACT_ERRNO","errnoRet":1}])
        self.assertEqual(set(result["syscalls"][-1]["names"]),prepare_seccomp.RING_SYSCALLS)
        self.assertIn("io_uring_setup",baseline["syscalls"][1]["names"])
        with self.assertRaises(ValueError):prepare_seccomp.prepare({"defaultAction":"SCMP_ACT_ALLOW","syscalls":[]})
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.capture = Path(self.directory.name)
        settings = {"OXCRAWL_KMS_KEY_ARN":render.KEY, "OXCRAWL_KMS_PUBLIC_KEY":base64.b64encode(b"p"*32).decode(),
                    "OXCRAWL_KMS_SIGNER_IDENTITY":"https://oxcrawl.com/", "OXCRAWL_KMS_EXPECTED_ROLE_ARN":render.WORKER,
                    "OXCRAWL_IO_POLICY":"migration", "CRAWL4RS_PARTITIONS":"256", "UNCHANGED":"fixture"}
        def task(family, names):
            return {"family":family,"taskRoleArn":render.WORKER,"networkMode":"host","taskDefinitionArn":family+":9",
                    "revision":9,"containerDefinitions":[{"name":n,"image":"baseline","environment":[{"name":k,"value":v} for k,v in settings.items()],
                        "secrets":[{"name":"EXISTING_SECRET","valueFrom":"existing-reference"}],"mountPoints":[{"sourceVolume":"existing","containerPath":"/state"}]} for n in names]}
        self.values = {"worker-task":{"taskDefinition":task("crawl4rs-worker",["admit","fetch-0","fetch-1"])},
            "browser-task":{"taskDefinition":task("crawl4rs-browser",["browser"])},
            "data-task":{"taskDefinition":{"taskDefinitionArn":"data:1","containerDefinitions":[{"name":"pd","command":["--client-urls=http://127.0.0.1:2379"]}]}},
            "key":{"KeyMetadata":{"Arn":render.KEY,"Origin":"AWS_KMS","KeySpec":"ECC_NIST_EDWARDS25519","KeyUsage":"SIGN_VERIFY","KeyState":"Enabled","MultiRegion":False}},
            "key-grants":{"Grants":[]},
            "sign-policy":{"PolicyDocument":render.document([{"Sid":"SignCrawlerRequestsOnly","Effect":"Allow","Action":"kms:Sign","Resource":render.KEY},
                {"Sid":"KeepEvidence","Effect":"Allow","Action":"s3:GetObject","Resource":"existing-evidence"}])},
            "bucket-policy":{"Policy":json.dumps(render.document([{"Sid":"KeepTLS","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"existing-bucket","Condition":{"Bool":{"aws:SecureTransport":"false"}}}]))}}
        for n in ["web","gateway"]:
            self.values[n+"-task"]={"taskDefinition":{"taskDefinitionArn":n+":8"}}
        self.save()
        self.params={"endpoint":"https://signer.example.com/v1/sign", "token_secret_arn":f"arn:aws:secretsmanager:{render.REGION}:{render.ACCOUNT}:secret:signer-fixture-abcdef",
            "signer_instance_id":"i-0123456789abcdef0", "pd_endpoints":"private-fixture:2379",
            "worker_image":f"{render.ACCOUNT}.dkr.ecr.{render.REGION}.amazonaws.com/crawl4rs@sha256:"+"a"*64,
            "browser_image":f"{render.ACCOUNT}.dkr.ecr.{render.REGION}.amazonaws.com/crawl4rs-browser@sha256:"+"b"*64}

    def save(self):
        manifest={}
        for name,value in self.values.items():
            data=json.dumps(value).encode()
            (self.capture/(name+".json")).write_bytes(data)
            manifest[name]={"sha256":hashlib.sha256(data).hexdigest(),"ok":True}
        (self.capture/"manifest.json").write_text(json.dumps(manifest))

    def test_removes_worker_signing_and_keeps_evidence_permissions(self):
        result=render.render(self.capture,self.params)
        self.assertEqual(result["worker-evidence-policy.json"]["Statement"],self.values["sign-policy"]["PolicyDocument"]["Statement"][1:])
        for name in ["worker-task.json","browser-task.json"]:
            for container in result[name]["containerDefinitions"]:
                if container["name"]=="admit":continue
                env={e["name"]:e["value"] for e in container["environment"]}
                self.assertFalse(any(n.startswith("OXCRAWL_KMS_") for n in env))
                self.assertNotIn("OXCRAWL_SIGNER_TOKEN",env)
                self.assertEqual(env["UNCHANGED"],"fixture")
                self.assertIn({"name":"OXCRAWL_SIGNER_TOKEN","valueFrom":self.params["token_secret_arn"]},container["secrets"])
                self.assertEqual(container["mountPoints"],[{"sourceVolume":"existing","containerPath":"/state"}])
        signer=result["signer-task.json"]
        self.assertEqual(signer["taskRoleArn"],render.SIGNER)
        self.assertEqual(signer["networkMode"],"awsvpc")
        self.assertTrue(signer["containerDefinitions"][0]["readonlyRootFilesystem"])
        self.assertEqual(signer["containerDefinitions"][0]["user"],"65532:65532")
        self.assertTrue(result["review.json"]["blockers"])
        self.assertEqual(result["review.json"]["status"],"review_only_not_approved_for_deployment")

    def test_key_policy_denies_signing_outside_broker_and_accidental_deletion(self):
        policy=render.key_policy()
        deny=next(s for s in policy["Statement"] if s["Sid"]=="DenyOtherSignersEvenWithIAMOrGrants")
        self.assertEqual(deny["Condition"]["ArnNotEquals"]["aws:PrincipalArn"],render.SIGNER)
        self.assertEqual(deny["Action"],"kms:Sign")
        self.assertTrue(any(s["Effect"]=="Deny" and "kms:ScheduleKeyDeletion" in s["Action"] for s in policy["Statement"]))
        self.assertFalse(any("kms:*" in s["Action"] for s in policy["Statement"]))
        guard=render.key_policy("35.79.9.186")["Statement"][-1]
        self.assertEqual(guard["Condition"]["NotIpAddress"]["aws:SourceIp"],"35.79.9.186/32")
        with self.assertRaises(ValueError):render.key_policy("127.0.0.1")

    def test_private_host_tls_pins_ca_only_for_signer_clients(self):
        params={**self.params,"transport_mode":"dedicated-host-tls","private_ca_der":base64.b64encode(b"public-ca-fixture").decode()}
        result=render.render(self.capture,params)
        task=result["signer-task.json"]
        self.assertEqual(task["networkMode"],"host")
        container=task["containerDefinitions"][0]
        self.assertEqual(container["command"][-1],"127.0.0.1:8090")
        self.assertFalse(any(e["name"]=="OXCRAWL_SIGNER_CA_DER" for e in container["environment"]))
        for c in result["worker-task.json"]["containerDefinitions"]:
            env={e["name"]:e["value"] for e in c["environment"]}
            self.assertEqual("OXCRAWL_SIGNER_CA_DER" in env,c["name"]!="admit")
            if c['name']!='admit':
                self.assertEqual(env['CRAWL4RS_SQPOLL'],'0')
                self.assertEqual(env['CRAWL4RS_KTLS'],'0')

    def test_wire_fixture_logs_only_the_controlled_marker_and_health_path(self):
        original=''
        for domain in ['oxcrawl.com','crawl4rs.ffgan.com']:
            original+=f'server {{\n    server_name {domain};\n}}\n'
            original+=f'server {{\n    server_name {domain};\n    location = /health {{\n        access_log off;\n        return 200;\n    }}\n}}\n'
        result=pause_template(original.encode(),'a'*32)
        self.assertEqual(result.count(b'if=$core_security_log'),2)
        self.assertIn(b'map $arg_security_fixture $core_security_log { default 0;',result)
        self.assertIn(b'$http_oxcrawl_billing',result)
        self.assertNotIn(b'$http_authorization',result)
        self.assertNotIn(b'$http_cookie',result)
        self.assertNotIn(b'\\n',result)

    def test_rejects_shared_hosts_tokens_aliases_and_unpinned_images(self):
        for key,value in [("signer_instance_id","i-0b3003927d50ebe23"),("worker_image","image:latest"),
                          ("endpoint","http://signer.example.com/v1/sign"),("endpoint","https://signer.example.com/sign?token=x"),
                          ("token_secret_arn","plaintext-secret"),("token","should-not-be-here")]:
            params={**self.params,key:value}
            with self.subTest(key=key,value=value),self.assertRaises(ValueError):render.render(self.capture,params)
        self.values["key"]["KeyMetadata"]["Origin"]="EXTERNAL"
        self.save()
        with self.assertRaises(ValueError):render.render(self.capture,self.params)

    def test_rejects_capture_tampering_and_existing_grants(self):
        (self.capture/"worker-task.json").write_text("{}")
        with self.assertRaises(ValueError):render.render(self.capture,self.params)
        self.values["key-grants"]["Grants"]=[{"GrantId":"unreviewed"}]
        self.save()
        with self.assertRaises(ValueError):render.render(self.capture,self.params)

    def test_rendering_never_modifies_capture_or_input_objects(self):
        before=copy.deepcopy(self.values)
        original={p.name:p.read_bytes() for p in self.capture.iterdir()}
        render.render(self.capture,self.params)
        self.assertEqual(self.values,before)
        self.assertEqual(original,{p.name:p.read_bytes() for p in self.capture.iterdir()})


if __name__=="__main__":unittest.main()
