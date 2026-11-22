# 横向扩展部署模型

区域协议 v2 的部署与迁移流程见 [regional/README.md](aws/regional/README.md)。
上线需验证实际容器、路由、恢复和发布门禁。副本配置上限尚未经过规模验收。
区域模式固定 256 分区并校验区域、分区数和协议版本；不能通过修改环境变量在线重分区。

生产集群将请求接入与执行分离。`TiKV` 是任务、去重、分区归属和租约的唯一事实来源；页面正文和二进制产物保存在 S3。任何 worker 都不依赖本地磁盘中的任务状态，因此可以独立地增加、缩减或替换副本。

```
客户端 → Gateway / Admit × N ──→ TiKV frontier ──→ HTTP fetch × N
                                      │                    │
                                      └────────────────→ Browser fetch × M
                                                         │
                                                        S3
```

## 三种无状态服务

所有服务必须使用相同的 `OXCRAWL_TIKV_PD`、`OXCRAWL_S3_BUCKET`、`OXCRAWL_S3_REGION` 与 `OXCRAWL_PARTITIONS`。不要把 PD 或 TiKV 放入 worker task，也不要把 SQLite 目录挂载为多个 task 的共享状态。`CRAWL4RS_*` 变量仅用于滚动升级期间的兼容。

| 服务 | 必需环境变量 | 扩缩依据 | 说明 |
| --- | --- | --- | --- |
| Admit | `OXCRAWL_ROLE=admit` | ALB 请求数、CPU、p95 延迟 | 仅验证并写入 frontier；至少两个副本跨可用区。 |
| HTTP fetch | `OXCRAWL_ROLE=fetch`、`OXCRAWL_WORKER_ROLE=http` | HTTP lane 的积压、吞吐、CPU、TiKV 延迟 | 每个副本认领部分逻辑分区；可单独扩容。 |
| Browser fetch | `OXCRAWL_ROLE=fetch`、`OXCRAWL_WORKER_ROLE=browser` | browser lane 的积压、Chromium CPU/内存 | 使用 `Dockerfile.browser`；不能与 HTTP lane 绑定为相同副本数。 |

每个 Fetch 进程启动时生成唯一副本 ID。区域 Terraform 默认给 Admit、HTTP 和 Browser 各配置两个副本，可以通过 `replicas` 分别设置。区域生产任务依赖 TiKV 和本区域 S3，启动时校验区域布局。HTTP 与 Browser 共享同一个 TiKV 请求预算，每个地区显式配置分配额度。

## 分区、租约与缩容

- 全集群使用一个不变的 `OXCRAWL_PARTITIONS` 值。上线后变更该值前必须排空 frontier。
- 分区数至少为**最大 fetch 副本数的两倍**。默认 256 支持最多 128 个 HTTP 或 browser fetch 副本仍保留两个分区/副本。
- 新副本通过心跳加入，现有副本在下一次认领刷新时释放多余分区；失效副本的分区在 15 秒租约到期后接管。
- 每个被领取的页面任务都每 60 秒异步续租。浏览器渲染、下载或对象存储写入超过初始租约时，其他副本不会重复执行它。
- 终止 worker 时先发送 `SIGTERM`，并给任务至少 60 秒 `stopTimeout`。worker 停止拉取、等待在途任务最多 30 秒；未完成项由租约到期后重新领取。

## ECS 建议

将 admit、HTTP fetch 与 browser fetch 分别建成 ECS service，使用 `awsvpc` 网络模式与 `ip` 类型的 ALB target group。只有 admit service 加入 ALB；fetch service 只暴露 `/health` 给 ECS。Terraform 分别配置三个服务的期望副本数。ECS 优先跨可用区放置和重新平衡任务，底层 EC2 capacity provider 启用 managed scaling 与 managed draining。

HTTP fetch 与 browser fetch 的任务定义分别设置 `OXCRAWL_DRAIN_CONCURRENCY`：起始值建议为 `128` 与 `8`，再根据出口带宽、目标站点礼貌限速和 Chromium 内存测量调整。扩容优先按每个 lane 的积压时间，而不是仅按总 CPU；浏览器工作负载与 HTTP 工作负载的资源曲线不同。

`deploy/aws/task-definition.json` 是单宿主历史部署，不适合作为横向扩展模板。新部署应以本文件的服务拆分为准，并把 TiKV/PD 作为独立三副本控制面运行。
