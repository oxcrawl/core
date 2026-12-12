"""Deployment identifiers for operator scripts.

Committed defaults live in production.example.env. A gitignored
production.local.env, or /etc/oxcrawl/production.env on a host, overrides
them. Process environment variables win over both files.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent
EXAMPLE = ROOT / "production.example.env"
LOCAL = ROOT / "production.local.env"
HOST = Path("/etc/oxcrawl/production.env")

_ACCOUNT = re.compile(r"\d{12}")
_INSTANCE = re.compile(r"i-[0-9a-f]{17}")
_RESOURCE = re.compile(r"(?:vpc|sg|vol)-[0-9a-f]{8,17}")


def _parse(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _merged() -> dict[str, str]:
    values = _parse(EXAMPLE)
    preset = {key: os.environ[key] for key in os.environ if key.startswith("OXCRAWL_")}
    override = os.environ.get("OXCRAWL_PRODUCTION_ENV", "")
    if override:
        values.update(_parse(Path(override)))
    else:
        values.update(_parse(HOST))
    values.update(_parse(LOCAL))
    for key, value in preset.items():
        if value != "":
            values[key] = value
    return values


class Config:
    def __init__(self, values: dict[str, str]) -> None:
        account = values.get("OXCRAWL_AWS_ACCOUNT", "")
        if not _ACCOUNT.fullmatch(account):
            raise ValueError("OXCRAWL_AWS_ACCOUNT must be a 12-digit AWS account")
        region = values.get("OXCRAWL_AWS_REGION", "ap-northeast-1")
        if not re.fullmatch(r"[a-z]{2}-[a-z]+-\d", region):
            raise ValueError("OXCRAWL_AWS_REGION must be an AWS region name")
        source = values.get("OXCRAWL_SOURCE_INSTANCE", "")
        signer = values.get("OXCRAWL_SIGNER_INSTANCE", "")
        if not _INSTANCE.fullmatch(source) or not _INSTANCE.fullmatch(signer):
            raise ValueError("instance ids must look like i- plus 17 hex characters")
        if source == signer:
            raise ValueError("the signer instance must differ from the source instance")
        vpc = values.get("OXCRAWL_VPC_ID", "")
        regional_vpc = values.get("OXCRAWL_REGIONAL_VPC_ID", "")
        group = values.get("OXCRAWL_CAPACITY_SECURITY_GROUP", "")
        if not _RESOURCE.fullmatch(vpc) or not _RESOURCE.fullmatch(regional_vpc):
            raise ValueError("VPC ids must be set in the production env file")
        if not _RESOURCE.fullmatch(group):
            raise ValueError("OXCRAWL_CAPACITY_SECURITY_GROUP must be a security group id")
        volumes = tuple(
            part.strip()
            for part in values.get("OXCRAWL_SNAPSHOT_VOLUMES", "").split(",")
            if part.strip()
        )
        if len(volumes) != 4 or any(not _RESOURCE.fullmatch(volume) for volume in volumes):
            raise ValueError("OXCRAWL_SNAPSHOT_VOLUMES must list four volume ids")
        key_id = values.get("OXCRAWL_KMS_KEY_ID", "")
        if not re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", key_id):
            raise ValueError("OXCRAWL_KMS_KEY_ID must be a KMS key UUID")
        email = values.get("OXCRAWL_SECURITY_EMAIL", "")
        if not re.fullmatch(r"[^@\s]+@[^@\s]+", email):
            raise ValueError("OXCRAWL_SECURITY_EMAIL must be an email address")
        cidr = values.get("OXCRAWL_DATA_TUNNEL_CIDR", "")
        if not re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}/\d{1,2}", cidr):
            raise ValueError("OXCRAWL_DATA_TUNNEL_CIDR must be an IPv4 CIDR")
        crawl_egress = values.get("OXCRAWL_CRAWL_EGRESS", "")
        signer_egress = values.get("OXCRAWL_SIGNER_EGRESS", "")
        if not re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}", crawl_egress):
            raise ValueError("OXCRAWL_CRAWL_EGRESS must be an IPv4 address")
        if not re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}", signer_egress):
            raise ValueError("OXCRAWL_SIGNER_EGRESS must be an IPv4 address")
        self.account = account
        self.region = region
        self.source_instance = source
        self.signer_instance = signer
        self.vpc_id = vpc
        self.regional_vpc_id = regional_vpc
        self.regional_cidr = values.get("OXCRAWL_REGIONAL_CIDR", "")
        self.capacity_security_group = group
        self.data_tunnel_cidr = cidr
        self.data_tunnel_address = cidr.split("/", 1)[0]
        self.crawl_egress = crawl_egress
        self.signer_egress = signer_egress
        self.snapshot_volumes = volumes
        self.kms_key_id = key_id
        self.kms_key_arn = f"arn:aws:kms:{region}:{account}:key/{key_id}"
        self.security_email = email
        self.registry = f"{account}.dkr.ecr.{region}.amazonaws.com"
        self.native_bucket = f"oxcrawl-native-release-{account}-tokyo"
        self.audit_bucket = f"oxcrawl-request-audit-{region}-{account}"
        self.security_bucket = f"oxcrawl-security-audit-{region}-{account}"
        self.results_bucket = values.get("OXCRAWL_RESULTS_BUCKET") or f"oxcrawl-{region}-{account}"
        self.oidc_subject_core = values.get("OXCRAWL_OIDC_SUBJECT_CORE", "")
        self.oidc_subject_gateway = values.get("OXCRAWL_OIDC_SUBJECT_GATEWAY", "")
        self.oidc_subject_web = values.get("OXCRAWL_OIDC_SUBJECT_WEB", "")


config = Config(_merged())
