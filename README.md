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

图依据当前仓库代码和部署配置。区域拓扑表示受支持的部署形态，生产启用状态由实际发布记录和探针确认。

```mermaid
---
config:
  theme: default
  layout: dagre
  flowchart:
    nodeSpacing: 28
    rankSpacing: 32
    curve: basis
---
flowchart TB
    GW["Gateway<br/>身份与配额<br/>区域路由"]
    subgraph REGION["任务归属区域"]
        ADMIT["Admit<br/>io_uring 入口<br/>来源校验"]
        TIKV[("区域 TiKV / PD<br/>队列、租约<br/>状态、共享预算")]
        FETCH["HTTP / Browser Fetch<br/>可替换进程 · 有界槽位<br/>共用内容流水线<br/>策略、提取、有界 CPU 池"]
        S3[("区域 S3<br/>正文与产物<br/>签名审计")]
        SIGN["隔离签名进程<br/>审计后签发"]
    end
    CHROME["外部 Chromium<br/>常驻进程<br/>独立上下文"]
    SITE["发布者站点"]
    KMS["AWS KMS · Ed25519"]

    GW <-->|"私有 RPC · 按任务归属路由"| ADMIT
    ADMIT <-->|"入队与查询"| TIKV
    TIKV -->|"分 lane 领取 · 唯一租约 token"| FETCH
    FETCH -->|"HTTP → Browser 事务移交"| TIKV
    FETCH -->|"按策略写入产物"| S3
    FETCH -->|"用当前租约提交结果与进度"| TIKV
    ADMIT -.->|"同步单页主动唤醒"| FETCH
    FETCH -.->|"符合条件的同步单页直返"| ADMIT
    FETCH -->|"按配置申请签名"| SIGN
    SIGN -->|"io_uring HTTP + SigV4"| KMS
    FETCH -->|"HTTP lane · io_uring"| SITE
    FETCH -->|"Browser lane · CDP"| CHROME
    CHROME --> SITE
```

区域契约由 region、256 个分区和协议版本组成。Gateway 将新任务就近提交，已有任务按 ID 路由。

虚线为同步单页加速路径。直返与持久化发布并行，直返不可用时按同一任务 ID 读取持久化结果。详细说明见[架构文档](docs/architecture.md)。
