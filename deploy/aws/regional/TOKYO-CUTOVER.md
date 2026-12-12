# Tokyo-only production cutover

Build a separate Tokyo high-availability stack in `ap-northeast-1`, migrate
state in a controlled window, then switch traffic. Preserve the existing
production services and authoritative state until rollback has been rehearsed.

```hcl
region           = "ap-northeast-1"
deployment_scope = "tokyo-only"
regional_rps     = 1
release_verified = false
```

This preserves the 1,000 milli-RPS configured in the two live HTTP fetch
containers. The Tokyo-only scope disables peer Gateway configuration and
peer listener/database permits. Use the existing Tokyo S3 content and audit
buckets subject to application permissions and backup verification. Both
buckets reported versioning enabled. Leave S3 lifecycle ownership with the
current owner.

## Inventory checked on 2026-11-28 SGT

- The historical ECS Worker, Browser, Gateway, Web and signer services
  all report zero desired and running tasks. `oxcrawl-data:1` reports one
  desired and running task. The SSM command history includes a successful
  native Core staging operation. Before planning traffic movement, verify
  the current ingress, active application units, release manifests and
  artifact digests on the source and signer hosts. Capture that live baseline
  for rollback.
- The account has a Tokyo Standard On-Demand EC2 quota of 16 vCPUs. The
  two running instances accounted for 4 vCPUs and were both in
  `ap-northeast-1d`. Default target ECS reservations
  total 18.5 vCPUs before the PD/TiKV hosts or deployment headroom.
- The dedicated VPC recorded as `OXCRAWL_REGIONAL_VPC_ID` currently has only
  the CIDR in `OXCRAWL_REGIONAL_CIDR` in `ap-northeast-1a`. That subnet's route table has an
  Internet Gateway route. No private multi-AZ placement and egress design
  was found in that VPC.
- The account listing returned no Tokyo ASGs, RDS instances, self-owned EBS
  snapshots or AWS Backup vaults. The three in-use PD, TiKV and PostgreSQL
  volumes are in `ap-northeast-1d`.
  These checks do not establish whether an independent backup exists.

## Entry gates

1. **Capacity and network.** Account for the old stack during cutover.
   One candidate is three 8-vCPU ECS hosts, two dedicated 2-vCPU signing
   hosts, three 2-vCPU PD hosts and three 4-vCPU TiKV hosts. With the 4
   existing vCPUs this requires 50 vCPUs before replacement headroom.
   Check instance offerings, available ENIs and budget before selecting and
   requesting the actual quota. Prepare three private data subnets and at
   least two public ALB subnets with the regional task subnets and an
   approved egress path. Confirm any publisher-allowlisted egress identities.
2. **Release inputs.** Prepare the pinned quorum AMI, separate compute
   fleets, regional task and execution roles, deployment state, RDS writer
   credentials, private Admit and signer TLS names and the public ALB
   certificate. Build reviewed image digests for all roles. Prove the
   exact container profiles, mandatory ring operations, regional signer
   trust, shared quota and current publisher policy against the isolated
   stack. Archive a real AWS plan after the prerequisites exist.
3. **Backups and restore.** Before redirecting any writes, capture an
   application-consistent PD/TiKV checkpoint, a PostgreSQL dump and the
   S3 version inventory. Restore into isolation and verify task owner IDs,
   pending work, idempotency keys, account and billing state, objects and
   audit evidence. Record backup IDs, checksums, restore timings and
   reconciliation totals.
4. **Approval.** Review the actual resource plan, restore evidence and
   timing, cutover observations, rollback triggers and post-cutover
   write ownership before any production apply or data migration.

## Change window

1. Stop new admission and drain active deliveries. Freeze Gateway account
   mutations before the final database capture. Record source readback and
   the recovery point. Abort the cutover if the drain or capture fails.
2. Restore into the rehearsed Tokyo destinations. Start signer and both
   fetch lanes before Admit, then Gateway and Web. Verify the stored
   regional contract and budget and prove synthetic create, fetch, cancel,
   legacy ID lookup, artifact and signing paths against the new endpoint.
3. Remove one data AZ and fail over the RDS writer in rehearsal, then check
   the same operations and cross-replica quota behavior. Confirm the
   approved production load test and placement gates before traffic
   rotation. Shift traffic in controlled increments at the existing Tokyo
   ingress. Keep Singapore and global latency routing outside this change.

## Rollback

Before target writes begin, restore the captured production ingress and
active application release baseline, then reopen the original writer.
Once the target accepts writes,
close admission on both sides and reconcile accepted jobs, account/billing
changes and stored artifacts before switching writer ownership. Restore or
replay only from the approved Tokyo recovery point. Keep DNS and the source
release identities recorded and retain the old volumes and snapshots until
reconciliation and the rollback window are complete.
