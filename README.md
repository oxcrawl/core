# oxcrawl Core

Rust crawling and task execution engine for oxcrawl. Core uses io_uring for its direct network and filesystem payload I/O.

## Build and verify

After installing the Linux prerequisites, build the worker and run the contributor checks. [Contributor guide](CONTRIBUTING.md)

```bash
cargo build --locked -p crawl4rs-cli
bash scripts/check-core.sh
```

The contributor guide also covers the worker capability probe and the database fixtures for integration tests.

## Architecture

Core 是区域执行数据面：Admit 接收任务，Fetch 持有执行租约，TiKV 保存权威任务状态；公网身份、配额和账务由 Gateway 管理。早期 Markdown 不代表持久化完成。

组件职责与请求时序见 [架构文档](docs/architecture.md)。

图展示代码支持的区域部署路径。各组件的启用状态以实际发布记录和探针为准。

```mermaid
---
config:
  flowchart:
    nodeSpacing: 32
    rankSpacing: 36
    wrappingWidth: 200
---
flowchart TB
    GW["Gateway<br/>认证、配额与区域路由"]
    subgraph REGION["任务归属区域 · Core"]
        ADMIT["Admit<br/>校验、入队与结果读取"]
        FETCH["HTTP Fetch / Browser Fetch<br/>分 lane 执行 · 共用内容流水线"]
        TIKV[("TiKV / PD<br/>队列、租约、状态与区域预算")]
        S3[("S3<br/>正文、产物与签名归档")]
        REDIS[("Redis · 可配置<br/>共享已验证的 robots 策略")]
        SIGN["隔离签名进程"]
    end
    CHROME["Chromium"]
    SITE["发布者站点"]
    KMS["AWS KMS"]

    GW <-->|"私有 HTTP · 提交 / 查询 / 等待"| ADMIT
    ADMIT <-->|"入队 · 查状态、结果与事件"| TIKV
    ADMIT -->|"按需读取产物"| S3
    FETCH <-->|"领取 · 事务移交 · 发布"| TIKV
    FETCH -->|"按保留策略写入"| S3
    FETCH <-->|"查询 / 缓存 robots"| REDIS
    FETCH -->|"HTTP · io_uring"| SITE
    FETCH -->|"Browser · CDP"| CHROME
    CHROME --> SITE
    FETCH -->|"按策略请求签名"| SIGN
    SIGN -->|"Ed25519"| KMS
    SIGN -->|"签名授权审计"| TIKV
    SIGN -->|"归档后放行"| S3
    ADMIT -.->|"提交后唤醒对应 lane"| FETCH
    FETCH -.->|"早期 Markdown / 提交后通知"| ADMIT
```

新任务提交至 Gateway 所在区域。已有任务按 ID 回到归属区域。每个区域固定使用 256 个分区，并校验协议版本。

虚线表示可配置的同步单页加速。早期 Markdown 与持久化发布并行。提交后通知触发按同一任务 ID 读回结果，通知缺失时继续轮询。只有持久化路径发布最终结果。详见[架构文档](docs/architecture.md)。
