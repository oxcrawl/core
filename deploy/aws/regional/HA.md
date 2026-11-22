# Regional high-availability rollout

Deploy the same Terraform root once per region. Use a distinct Terraform state
and a short resource name in each region. Keep the existing Tokyo stack and
its DNS records available during rehearsal.

| Module input | Resources and boundaries |
| --- | --- |
| `quorum` | Six private EC2 instances across three AZs, one PD and one TiKV per AZ. PD uses three initial members and three location-aware TiKV replicas. Each host retains its encrypted EBS root volume and stable primary ENI. Terraform protects both resources from deletion or replacement. |
| `gateway_database` | One private RDS PostgreSQL 17 Multi-AZ writer and standby with enforced TLS, encrypted storage, fourteen days of backups, deletion protection and a final snapshot. Enable this input in the chosen writer region only. |
| `admit_tls` | Private HTTPS name and ACM certificate for the regional Admit ALB. Both Gateway regions can reach the owning region's Admit listener over the private interconnect. |
| `application` | At least two Gateway tasks and two Web tasks on distinct hosts, with AZ spread and rebalancing. The regional HTTPS ALB rewrites `/api/*` to the API, routes `/v1/*` directly, and serves the Web image by default. |
| `signing_service` | At least two signing brokers on a dedicated regional ASG and ECS cluster. The private listener verifies client certificates. The brokers share the regional TiKV signing authority and regional KMS key. |

All five inputs are optional so existing regional Terraform plans can be
reviewed independently. The database, application and signer are guarded by
the existing `release_verified` check. Regional production releases use
pinned Gateway, Web, HTTP and Browser digests. The included topology test
shows all required object fields. Use the actual ACM names and item values
for both regions when creating a deployment plan.

For an initial Tokyo-only deployment, use the [Tokyo cutover plan](TOKYO-CUTOVER.md).

## Provision and rehearse

1. Record the existing Tokyo task definitions, PD member and TiKV store
   inventory, regional cluster contract, origin allocation, data volumes,
   gateway database, public evidence endpoints and credentials references.
   Archive state and generate a plan for each new stack. Review overlapping
   network ranges, security group rules and route-table ownership.
2. Build and verify a private EC2 AMI with the approved, checksummed
   `/usr/local/bin/pd-server` and `/usr/local/bin/tikv-server`, cloud-init,
   systemd, and the SSM agent if used. The module never downloads binaries at
   boot. The PD/TiKV AMI and the worker/signing ASGs need independent capacity.
   Register the ASG instances in at least two AZs with enough headroom for
   replacement tasks on distinct hosts.
3. Provision the new quorum and one shared PostgreSQL writer before the
   Gateway wave. Tokyo and Singapore both use the **same writer DNS name**
   in `application.database_writer_hostname` and the DSN stored in each
   region. Allow the migration runner's security group while creating the
   least-privilege login and restoring production account data. The app validates
   the DSN hostname and verifies the certificate against `OXCRAWL_DATABASE_CA_PEM`. Use a dedicated application login and
   the relevant RDS CA chain. Supply the database CA and DSN through local
   secret references. Size connection capacity for sixteen per Gateway
   replica plus rolling replacements and administrative connections.
4. Provision the [private interconnect](../peer-network/main.tf) between the
   two VPCs in the same AWS account. Each Admit private hosted zone must
   already be associated with its own VPC. The interconnect adds the other
   association and routes both ways. Include the RDS subnet route tables on
   the writer side. Scope peer listener and database rules to actual peer
   Gateway task subnet CIDRs. Verify DNS and TLS to both Admit names and the
   writer from both VPCs. Use ACM certificates with a public trust chain for
   the private Admit names, since the Gateway uses its Web PKI trust store
   for worker HTTPS. Keep Core's TiKV and S3 paths regional.
5. Roll out the signer and prove it on dedicated capacity with actual
   container io_uring, certificate verification, KMS signing, and a rejected
   stale lease. The signing execution and task roles remain separate from
   fetch roles. Scope the KMS task role to its regional key and the audit
   bucket. The regional worker's CA pin must verify the signer ALB
   certificate chain and the ALB trust store must trust the fetch client
   certificates. Test directory signature retrieval for the actual public
   Host header. The Web digest must contain the existing static signing
   keys, egress document and crawler policy. Build it with
   `pack-web-evidence.sh BASE_DIGEST PUBLIC_FILES_DIR OUTPUT_TAG` after
   staging `oxcrawl-signing-keys.json`, `oxcrawl-egress.json` and
   `crawler-auth.txt` from the approved public release. Verify those paths
   alongside the evidence paths forwarded to the HTTP fetch service.
6. Upgrade both fetch lanes before Admit, then roll out Gateway and Web.
   Gateways share quota policy and durable histories. Any worker recovering
   a saved submission must use the original region. Legacy UUIDs and existing
   unqualified artifact keys belong to Tokyo. Give each Gateway only the
   regional Admit credentials it needs. Keep public ALB append-mode client
   forwarding and restrict Gateway task ingress to that ALB security group.
   Revalidate existing WAF, request limits and public endpoint behavior if
   those protections were previously provided by the historical edge.
7. In the isolated environment, stop one TiKV and one PD in the same AZ,
   confirm writes and reads still succeed, then restore and confirm replica
   placement. Force an RDS AZ failover and test that both Gateway replicas
   reconnect through writer DNS while quota limits and idempotency still
   hold. Kill a Gateway and signer task after accepting work and verify
   continuation, signature and lease correctness. Test foreign-region read,
   cancel, legacy job lookup, artifacts, recovery and owning-region outage.
   Exercise all current Web and evidence endpoints before enabling DNS.
8. Before production cutover, freeze admission and quiesce writers. Capture
   paired PD/TiKV and S3 backups and a native PostgreSQL backup, and prove
   restores in an isolated stack. Validate owners, idempotency keys,
   pending holds, durable queues, counters, checksums and inventory before
   reopening. Preserve old task IDs and exhaust the approved Tokyo
   publisher-budget migration before admitting Singapore traffic. Archive
   the real plans, recovery timings and rollback steps for approval.
   Apply global routing only after the owner-route and restore gates pass.

For rollback, stop new writes before changing database or queue ownership.
Keep one authoritative writer. Repoint traffic only to verified revisions and
a consistent state snapshot. Recover an individual failed quorum member
through the TiKV/PD membership procedures and retained volume or replacement
plan. Never replace all nodes with empty data directories to resolve a boot
failure.

RDS Multi-AZ covers an AZ failure in the writer region. Loss of that entire
region requires a separately approved database recovery and writer promotion
plan. During writer loss, all Gateway replicas fail admission closed. Core
queues remain in their owning regions.

### Storage encryption before cutover

Use a KMS key ARN in the deployment region for the quorum volumes and in the
writer region for the Gateway database. Terraform checks the ARN region during
planning. Verify that each key is enabled, supports symmetric encryption and
belongs to the approved account. Check key access for provisioning and restore
before relying on a backup. Confirm encryption and key identity on the restored
EBS volumes, RDS instance and resulting backups. See
[EBS and KMS](https://docs.aws.amazon.com/kms/latest/developerguide/services-ebs.html)
and [RDS encryption](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Overview.Encryption.html).

### PD and TiKV transport before cross-host cutover

The legacy Tokyo workers reach PD through a loopback host alias on the shared
host. In the regional quorum template, PD client and peer addresses use HTTP
on private ENIs. The current Core TiKV integration uses the SDK default
transport. Private subnet placement limits network exposure. Verify encrypted
transport separately before using the cross-host topology for approved sources.
Core rejects explicit HTTPS PD URLs until TLS is configured because the SDK's
default client would otherwise select HTTP.

Rehearse the change on an isolated quorum with certificates for PD client and
peer addresses, TiKV advertised addresses, and each authorized Core client.
Validate authentication and certificate names on both PD and TiKV connections,
including endpoints returned after leader changes. Confirm that missing or
untrusted credentials fail, then repeat lease fencing, restart and restore
tests with admission closed. A change to the TiKV SDK constructor changes the
exact integration call site recorded in `scripts/io-contract.json` and must
be reviewed against the I/O contract. See
[PingCAP component TLS configuration](https://docs.pingcap.com/tidb/stable/enable-tls-between-components/).
