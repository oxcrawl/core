# Core 架构

图依据当前仓库代码和部署配置。区域拓扑表示受支持的部署形态，生产启用状态由实际发布记录和探针确认。

```mermaid
flowchart TB
    GW["Gateway<br/>身份 · 配额 · 区域路由"]
    subgraph REGION["拥有任务的区域 · region / 256 分区 / protocol version"]
        direction TB
        ADMIT["Admit<br/>io_uring 入口 · 来源校验"]
        TIKV[("区域 TiKV / PD<br/>frontier · 租约 · 状态 · 预算")]
        subgraph FETCH["可替换 Fetch 进程 · 有界槽位"]
            direction LR
            HTTP["HTTP lane<br/>按主机分片的 io_uring reactor"]
            BROWSER["Browser lane<br/>ring 启动文件和管道 · CDP"]
            PIPE["Rust 内容流水线<br/>策略 · 提取 · 有界 CPU 池"]
            HTTP --> PIPE
            BROWSER --> PIPE
        end
        S3[("区域 S3<br/>正文 · 产物 · 签名审计")]
        SIGN["隔离签名进程<br/>io_uring 入口 · 审计后签发"]
        ADMIT -->|"原子入队 / 状态、分页、取消"| TIKV
        ADMIT -->|"按策略读取正文和产物"| S3
        TIKV -->|"原子领取 + 唯一 token"| HTTP
        TIKV -->|"领取 browser lane 工作"| BROWSER
        HTTP -->|"符合策略时，事务移交 lane"| TIKV
        HTTP -->|"按配置在发请求前授权"| SIGN
        BROWSER -->|"按配置在发请求前授权"| SIGN
        SIGN -->|"验证投递、记审计事件"| TIKV
        SIGN -->|"条件写审计对象"| S3
        PIPE -->|"持久化获准的输出"| S3
        PIPE -->|"校验当前 token，提交结果与进度"| TIKV
    end
    CHROME["外部 Chromium · 渲染 / 页面网络"]
    SITE["发布者站点"]
    KMS["AWS KMS · Ed25519"]
    GW -->|"私有 RPC · 新任务就近，读写按 ID 归属"| ADMIT
    HTTP -->|"直接 ring 传输"| SITE
    BROWSER -->|"CDP"| CHROME
    CHROME --> SITE
    SIGN -->|"ring HTTP + SigV4"| KMS
```

## 请求和恢复路径

- **接收与执行。** Gateway 提交 scrape、crawl、batch 或 map。Admit 校验来源和请求参数，把工作写入区域 TiKV。Fetch 按 lane 心跳、申请分区并按空闲槽位领取。同步结果由 Admit 等待并读回，分页和 SSE 读取持久化结果及事件。
- **提交与重投。** 投递 token 随重领变化。续租、确认、结果发布以及 HTTP → Browser 移交都需要当前租约。进程退出后由同区域副本接手，旧 token 失效。region~UUID 固定任务归属，历史无前缀 ID 归 Tokyo。发布者请求预算在区域内由 HTTP 和 Browser 共享，跨区使用明确分配。
- **输出与审计。** 来源和保留策略决定正文、产物和投影的保存方式。TiKV 持久化状态和对象引用，S3 保存被授权的对象。启用签名时，隔离进程调用 KMS，先存档授权再放行。启用审计锚定时，通过 TiKV 租约选出执行者并提交 RFC 3161 时间戳。
- **运行边界。** Core 的直接网络和文件载荷走 io_uring，包括 DNS、HTTP/1.1、HTTP/2 和 Chromium 启动文件与管道。Tokio 用于编排、有界通道和计时，同时承载已记录的第三方客户端。TiKV、S3、CDP、内部 RPC、Webhook 的上游客户端传输按 I/O 合约排除。Chromium 的站点网络属于它自己的进程。配置启用的文档解析与 LLM 连接复用 Core 的 ring HTTP 客户端。
- **部署与就绪。** Admit、HTTP Fetch、Browser Fetch 和隔离签名进程按职责部署。区域 Terraform 和 Tokyo 原生 slot 方案共享同一任务契约。监管进程可替换或回滚本地实例，任务留在区域数据面。目标运行环境必须通过强制 ring 探针以及对应的协议、取消、fencing 和 failover 验证。

源码入口包括 [CLI](../crates/cli/src/main.rs)、[Admit 与 Fetch](../crates/server/src/service.rs)、[内部 HTTP](../crates/server/src/internal.rs)、[io_uring reactor](../crates/fetch-uring/src/engine.rs)、[内容处理](../crates/core/src/pipeline.rs) 和 [区域数据面](../crates/control/src/tikv.rs)。部署说明见 [区域拓扑](../deploy/aws/regional/README.md) 和 [原生发布](../deploy/aws/fast-release/README.md)，边界见 [I/O 合约](io-migration.md) 和 [请求签名](request-signing.md)。
