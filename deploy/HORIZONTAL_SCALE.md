# Horizontal Scaling Deployment Model

See the [regional deployment guide](aws/regional/README.md) for the regional protocol v2 deployment and migration. Before release, verify the actual container, routing, recovery, and release gates. The upper replica limit has yet to be verified at scale.

Regional mode uses 256 partitions and validates region, partition count, and protocol version. Repartitioning cannot be performed online by changing environment variables.

Production separates admission from execution. TiKV is the source of truth for tasks, deduplication, partition ownership, and leases. S3 stores page bodies and binary artifacts. Workers hold no task state on local disk and can be independently added, removed, or replaced.

```
Client --> Gateway / Admit x N --> TiKV frontier --> HTTP fetch x N
                                        |                    |
                                        +---------------> Browser fetch x M
                                                             |
                                                            S3
```

## Three stateless services

All services must use the same `OXCRAWL_TIKV_PD`, `OXCRAWL_S3_BUCKET`, `OXCRAWL_S3_REGION`, and `OXCRAWL_PARTITIONS`. Run PD and TiKV outside worker tasks. Never share task state by mounting a SQLite directory across tasks. The `CRAWL4RS_*` variables exist for rolling-upgrade compatibility.

| Service | Required environment | Scaling signals | Details |
| --- | --- | --- | --- |
| Admit | `OXCRAWL_ROLE=admit` | ALB request count, CPU, p95 latency | Validates requests and writes to the frontier. Run at least two replicas across availability zones. |
| HTTP fetch | `OXCRAWL_ROLE=fetch`, `OXCRAWL_WORKER_ROLE=http` | HTTP lane backlog, throughput, CPU, TiKV latency | Each replica claims a subset of logical partitions. Scale independently. |
| Browser fetch | `OXCRAWL_ROLE=fetch`, `OXCRAWL_WORKER_ROLE=browser` | Browser lane backlog, Chromium CPU and memory | Uses `Dockerfile.browser`. Scale independently of the HTTP lane. |

Each fetch process generates a unique replica ID at startup. Regional Terraform configures two replicas each for Admit, HTTP, and Browser by default. Set individual counts through `replicas`. Regional production tasks use TiKV and regional S3 and validate the regional layout on startup. HTTP and Browser share a TiKV-backed request budget, with an explicit allocation for each region.

## Partitions, leases, and scale-in

- Use one immutable `OXCRAWL_PARTITIONS` value throughout the cluster. Drain the frontier before changing it after launch.
- Provide at least twice as many partitions as the maximum fetch replica count. The default of 256 allows up to 128 replicas in either fetch lane while retaining two partitions per replica.
- New replicas join by sending heartbeats. Existing replicas release excess partitions at their next claim refresh. Partitions from failed replicas can be taken over after their 15-second lease expires.
- Each claimed page task renews its lease asynchronously every 60 seconds. This keeps other replicas from repeating browser rendering, downloads, or object storage writes that exceed the initial lease.
- Send `SIGTERM` to terminate a worker and give the task a `stopTimeout` of at least 60 seconds. The worker stops claiming tasks and gives in-flight work up to 30 seconds. Unfinished work becomes claimable after its lease expires.

## ECS recommendations

Create separate ECS services for Admit, HTTP fetch, and Browser fetch. Use `awsvpc` networking and an ALB target group of type `ip`. Attach only Admit to the ALB. Fetch services expose only `/health` to ECS. Set the desired count for each service independently in Terraform. Prefer ECS placement across availability zones and rebalancing. Enable managed scaling and managed draining on the EC2 capacity provider.

Start `OXCRAWL_DRAIN_CONCURRENCY` at `128` for HTTP fetch and `8` for Browser fetch. Tune against egress bandwidth, per-site rate limits, and measured Chromium memory usage. Use each lane's backlog age as the primary scaling signal because the two lanes have different resource profiles.

`deploy/aws/task-definition.json` describes the historical single-host deployment. For new deployments, use the split services described here and run TiKV/PD as a separate three-replica control plane.
