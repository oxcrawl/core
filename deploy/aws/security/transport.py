#!/usr/bin/env python3
"""Generate separate TLS identities and deploy bounded mutually authenticated data tunnels."""
import base64
import datetime
import ipaddress
import json
from cryptography import x509
from cryptography.hazmat.primitives import hashes,serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID,ExtendedKeyUsageOID
from ops import ROOT,SOURCE_INSTANCE,aws,load,save,secret,ssm_start,ssm_wait,wait_snapshots
import render


def pki(signer_ip):
    now=datetime.datetime.now(datetime.timezone.utc)
    key=ec.generate_private_key(ec.SECP384R1())
    name=x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,"Oxcrawl isolated transport CA 2026")])
    ca=x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key()).serial_number(x509.random_serial_number()).not_valid_before(now-datetime.timedelta(minutes=5)).not_valid_after(now+datetime.timedelta(days=365)).add_extension(x509.BasicConstraints(ca=True,path_length=0),True).add_extension(x509.KeyUsage(False,False,False,False,False,True,True,False,False),True).sign(key,hashes.SHA384())
    pem=lambda obj:obj.public_bytes(serialization.Encoding.PEM).decode()
    private=lambda k:k.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()
    def leaf(common,ip,client=False):
        k=ec.generate_private_key(ec.SECP256R1())
        subject=x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,common)])
        c=x509.CertificateBuilder().subject_name(subject).issuer_name(name).public_key(k.public_key()).serial_number(x509.random_serial_number()).not_valid_before(now-datetime.timedelta(minutes=5)).not_valid_after(now+datetime.timedelta(days=90)).add_extension(x509.BasicConstraints(ca=False,path_length=None),True).add_extension(x509.SubjectAlternativeName([x509.DNSName(common),x509.IPAddress(ipaddress.ip_address(ip))]),False).add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]+([ExtendedKeyUsageOID.CLIENT_AUTH] if client else [])),False).sign(key,hashes.SHA384())
        return {"ca":pem(ca),"certificate":pem(c)+pem(ca),"private_key":private(k)}
    issuer=secret("oxcrawl/security/transport-issuer",json.dumps({"ca":pem(ca),"private_key":private(key)}))
    aws("secretsmanager","put-resource-policy",payload={"SecretId":issuer["ARN"],"BlockPublicPolicy":True,"ResourcePolicy":json.dumps(render.document([
        {"Effect":"Deny","Principal":"*","Action":"secretsmanager:*","Resource":"*","Condition":{"ArnNotEquals":{"aws:PrincipalArn":[render.ROOT,render.ADMIN]}}}]))})
    data_ip=render.config.data_tunnel_address
    source=secret("oxcrawl/security/source-transport",json.dumps(leaf("core-data-source",data_ip)))
    signer=secret("oxcrawl/security/signer-transport",json.dumps(leaf("core-signer",signer_ip,True)))
    return save("transport-secrets.json",{"issuer":issuer,"source":source,"signer":signer,
        "ca_der":base64.b64encode(ca.public_bytes(serialization.Encoding.DER)).decode(),"leaf_expires":(now+datetime.timedelta(days=90)).isoformat(),"signer_ip":signer_ip})


def configs(signer_ip):
    data_ip=render.config.data_tunnel_address
    header="""foreground = yes
pid =
debug = notice
setuid = nobody
setgid = nobody
cert = /etc/oxcrawl-transport/identity.crt
key = /etc/oxcrawl-transport/identity.key
CAfile = /etc/oxcrawl-transport/ca.crt
sslVersionMin = TLSv1.2
TIMEOUTconnect = 5
TIMEOUTbusy = 10
TIMEOUTclose = 0
TIMEOUTidle = 600
"""
    source=header
    for label,port,backend in [("pd",9444,2379),("tikv",9445,20160)]:
        source+=f"\n[{label}]\naccept = {data_ip}:{port}\nconnect = 127.0.0.1:{backend}\nverifyChain = yes\ncheckHost = core-signer\n"
    signer=header+f"\n[signer-https]\naccept = {signer_ip}:443\nconnect = 127.0.0.1:8090\n"
    for label,port,backend in [("pd",9444,2379),("tikv",9445,20160)]:
        signer+=f"\n[{label}-client]\nclient = yes\naccept = 127.0.0.1:{backend}\nconnect = {data_ip}:{port}\nverifyChain = yes\ncheckHost = core-data-source\nsni = core-data-source\n"
    return source,signer


def install_script(secret_arn, config):
    encoded=base64.b64encode(config.encode()).decode()
    return """set -euo pipefail
umask 077
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y --no-install-recommends stunnel4 >/dev/null
mkdir -p /etc/oxcrawl-transport
aws secretsmanager get-secret-value --region ap-northeast-1 --secret-id 'SECRET' --query SecretString --output text | python3 -c 'import sys,json,pathlib;d=json.load(sys.stdin);p=pathlib.Path("/etc/oxcrawl-transport");[(p/name).write_text(d[key]) for name,key in [("ca.crt","ca"),("identity.crt","certificate"),("identity.key","private_key")]];[(p/name).chmod(0o600) for name in ["ca.crt","identity.crt","identity.key"]]'
printf '%s' 'CONFIG' | base64 -d > /etc/oxcrawl-transport/stunnel.conf
chmod 600 /etc/oxcrawl-transport/stunnel.conf
cat > /etc/systemd/system/oxcrawl-signing-transport.service <<'EOF'
[Unit]
Description=Restricted Oxcrawl signing TLS transport
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
ExecStart=/usr/bin/stunnel4 /etc/oxcrawl-transport/stunnel.conf
Restart=on-failure
RestartSec=3
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
MemoryMax=128M
TasksMax=128
LimitNOFILE=512
[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now oxcrawl-signing-transport
systemctl is-active oxcrawl-signing-transport
""".replace("SECRET",secret_arn).replace("CONFIG",encoded)


def main():
    if not wait_snapshots():raise RuntimeError("rollback snapshots must complete before changing source host networking")
    instance=load("signer-instance.json")["Instances"][0]["InstanceId"]
    info=aws("ec2","describe-instances","--instance-ids",instance)["Reservations"][0]["Instances"][0]
    signer_ip=info["PrivateIpAddress"]
    materials=pki(signer_ip) if not (ROOT/"transport-secrets.json").exists() else load("transport-secrets.json")
    source_role=load("source-profile-before.json")["InstanceProfile"]["Roles"][0]["RoleName"]
    for role_name,secret_arn in [(source_role,materials["source"]["ARN"]),("oxcrawl-signing-instance",materials["signer"]["ARN"])]:
        aws("iam","put-role-policy","--role-name",role_name,"--policy-name","SigningTransportReadV1","--policy-document",json.dumps(render.document([{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":secret_arn}])))
    sg=load("signer-sg.json")["GroupId"]
    capacity=render.config.capacity_security_group
    save("source-sg-before.json",aws("ec2","describe-security-groups","--group-ids",capacity))
    save("source-tls-ingress.json",aws("ec2","authorize-security-group-ingress",payload={"GroupId":capacity,"IpPermissions":[{"IpProtocol":"tcp","FromPort":9444,"ToPort":9445,"UserIdGroupPairs":[{"GroupId":sg,"Description":"Approved signing host mTLS data tunnels only"}]}]}))
    source,signer=configs(signer_ip)
    save("transport-config-public.json",{"source":source,"signer":signer})
    source_command=ssm_start(SOURCE_INSTANCE,install_script(materials["source"]["ARN"],source),"install-source-transport")
    signer_command=ssm_start(instance,install_script(materials["signer"]["ARN"],signer),"install-signer-transport")
    save("transport-install-pending.json",{"source":source_command,"signer":signer_command})
    print(json.dumps({"status":"transport installation started","signer_instance":instance,"leaf_expires":materials["leaf_expires"]}))


if __name__=="__main__":main()
