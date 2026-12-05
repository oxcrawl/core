# Core 架构

图依据当前仓库代码和部署配置。区域拓扑表示受支持的部署形态，生产启用状态由实际发布记录和探针确认。

总览图见 [README 的架构章节](../README.md#architecture)。

## 组件职责与跨仓库契约

| 组件 | 职责 | 不负责 |
| --- | --- | --- |
| Admit | 内部请求接收、任务入队、结果读取和等待 | 站点抓取、用户账务 |
| HTTP / Browser Fetch | 分区领取、租约续期、抓取与内容处理 | 公网认证、配额结算 |
| 区域 TiKV | 任务、分区、租约、事件及结果元数据 | 用户账号账本 |
| 对象存储 | 按策略保存正文、产物及归档 | 任务调度 |
| Gateway（独立仓库） | 公网 API、租户认证、配额和账务 | 直接抓取站点 |

```mermaid
sequenceDiagram
    participant G as Gateway
    participant A as Admit
    participant T as Regional TiKV
    participant F as Fetch lane
    participant O as Object storage
    G->>A: Submit
    A->>T: Admit task
    A-->>G: Task identity
    F->>T: Claim with lease
    F->>F: Fetch and process
    opt Eligible fast path
        F-->>A: Early Markdown
        A-->>G: Provisional result
    end
    F->>O: Store retained artifacts
    F->>T: Fenced durable publication
    F-->>A: Commit notification (optional)
    G->>A: Wait or read by task ID
    A->>T: Read committed state
    A-->>G: Durable result
```

图为逻辑交互，不限定同步接口的实际响应顺序；早期结果和通知均不是持久化确认。Gateway 的账务及公开响应契约见 [Gateway 架构](https://github.com/oxcrawl/gateway/blob/main/docs/architecture.md)。

## 请求和恢复路径

- **接收与执行。** Gateway 提交 scrape、crawl、batch 或 map。Admit 校验来源和请求参数，把工作写入区域 TiKV。Fetch 按 lane 心跳、申请分区并按空闲槽位领取。申请分区时会分批清理过期心跳，扫描未覆盖全部成员时保留现有有效分区。分页和 SSE 读取持久化结果及事件。Browser Fetch 可预热常驻 Chromium，复用进程的无会话抓取使用独立上下文，页面结束后销毁该上下文。
- **同步单页。** 配置了私有端点时，Admit 可主动唤醒 HTTP 或 Browser Fetch。Admit 可在入队前为符合条件的请求预留有界通知槽。通过策略、计费、租约和大小校验后，两条 lane 均可返回早期 Markdown，持久化发布并行推进。发布成功后，Fetch 发送只含任务 ID 的提交通知，Admit 收到通知后读回已提交页面。等待使用调用方时限，通知未到或槽位不可用时仍按同一任务 ID 轮询。流式调用可先收到预览，最终页面以持久化发布为准。[抓取语义](crawling-semantics.md#synchronous-page-latency)
- **提交与重投。** 投递 token 随重领变化。续租、确认、结果发布以及 HTTP → Browser 移交都需要当前租约。运行中的抓取与状态查询并行推进，每次状态查询和续租各有 10 秒超时。续租失败时停止该次执行，交由队列重投。分区声明刷新失败时，Worker 清除本地分区列表，等到下一次刷新成功后再领取新任务。失败后的重试间隔为 5 秒，期间的队列唤醒不会提前触发重试。TiKV 在写入分区声明的事务中验证 Worker 的心跳，停机删除心跳后，延迟的刷新不能重新创建分区声明。TiKV 发放投递租约时在同一事务中验证分区归属，接管事务会使旧 Worker 的冲突领取失效。批量领取部分失败时，已确认提交的投递继续执行。Fetch 收到关闭信号后停止发起新领取，在 30 秒总排空时限内最多等当前领取返回 1 秒，再用剩余时间处理已收到的投递，随后取消未完成的任务并停止续租。排空后释放分区并唤醒同区域副本，失败时分区声明会自然到期。提交结果未知的领取和未完成的投递由原有租约机制恢复，重领会使旧 token 失效。region~UUID 固定任务归属，历史无前缀 ID 归 Tokyo。发布者请求预算在区域内由 HTTP 和 Browser 共享，跨区使用明确分配。
- **robots 策略缓存。** Fetch 进程优先使用本地缓存。符合共享条件的冷查询先读 Redis，缓存未命中或不可用时按正常流程访问站点。发布者预算与冷却仍由区域 TiKV 管理。[robots 缓存语义](crawling-semantics.md)
- **输出与审计。** 来源和保留策略决定正文、产物和投影的保存方式。TiKV 持久化状态和对象引用，S3 保存被授权的对象，Admit 按需读取。S3 适配器和本地对象后端都将单个对象限制在 64 MiB。S3 逐块读取并校验声明长度，超限对象和不完整的响应会返回错误。启用签名时，隔离进程验证投递并调用 KMS，通过 TiKV 记录审计事件并在 S3 存档授权后放行。启用审计锚定时，通过 TiKV 租约选出执行者并提交 RFC 3161 时间戳。
- **运行边界。** Core 的直接网络和文件载荷走 io_uring，包括 DNS、HTTP/1.1、HTTP/2 和 Chromium 启动文件与管道。Tokio 用于编排、有界通道和计时，同时承载已记录的第三方客户端。TiKV、S3、CDP、内部 RPC、Webhook 的上游客户端传输按 I/O 合约排除。Chromium 的站点网络属于它自己的进程。配置启用的文档解析与 LLM 连接复用 Core 的 ring HTTP 客户端。

内部 RPC 客户端也按 64 MiB 上限读取单个产物。错误响应正文最多读取 16 KiB，超限时返回 HTTP 状态。
内部 RPC 客户端在有界 CPU 池中拼接并解码成功响应的 JSON。worker 使用同一类执行器编码页面、批量结果和每条 NDJSON 记录。
旧版同步执行和任务查询接口的整包 JSON 上限为 64 MiB，按最终编码字节数计算。NDJSON 流仍按记录交付。
分页结果接口同样使用 64 MiB 的 JSON 预算。worker 在读取正文前校验已声明的大小，并逐页编码。超限时整批报错，调用方可用原游标和更小的 `limit` 重试。请求允许最多 101 条记录，包含网关判断下一页所需的额外一条。每个 worker 进程最多同时处理四个分页请求，响应正文释放后归还名额。名额用尽时，内部接口直接返回 HTTP 503。
事件轮询按每批最多 256 条存储记录扫描。只有内部或已过期事件的批次会在 worker 内继续扫描，扫描超时返回错误。每个 worker 同时处理最多四个事件轮询，每个编码响应最多 64 MiB。响应装不下整批时，worker 返回能容纳的连续事件，调用方按最后收到的事件序号续读。单条事件超限时返回错误，保留调用方的游标。
- **部署与就绪。** Admit、HTTP Fetch、Browser Fetch 和隔离签名进程按职责部署。部署文档记录 Tokyo 应用服务运行在原生 systemd 单元，区域 Terraform 容器模板共享同一任务契约。监管进程可替换或回滚本地实例，任务留在区域数据面。目标运行环境必须通过强制 ring 探针以及对应的协议、取消、fencing 和 failover 验证。[AWS 部署说明](../deploy/aws/README.md)

Fetch 提供 `GET /internal/metrics`，使用与其他 Fetch 内部请求相同的 `x-internal-token`。TiKV 支持的 `oxcrawl_frontier_partition_pulls_total` 是进程内累计计数，按 `lane`（`http` 或 `browser`）和 `outcome`（`success` 或 `error`）区分。一次队列扫描可以同时增加两种计数。成功代表分区读取结束，也包括空队列，任务是否完成仍取决于持久化结果。抓取每个 Fetch 实例可观察局部错误，进程重启后计数归零。

源码入口包括 [CLI](../crates/cli/src/main.rs)、[Admit 与 Fetch](../crates/server/src/service.rs)、[内部 HTTP](../crates/server/src/internal.rs)、[io_uring reactor](../crates/fetch-uring/src/engine.rs)、[内容处理](../crates/core/src/pipeline.rs) 和 [区域数据面](../crates/control/src/tikv.rs)。部署说明见 [区域拓扑](../deploy/aws/regional/README.md) 和 [原生发布](../deploy/aws/fast-release/README.md)，边界见 [I/O 合约](io-migration.md) 和 [请求签名](request-signing.md)。
