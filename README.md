# oxcrawl Core

Rust crawling and task execution engine for oxcrawl. Core prioritizes io_uring for direct network and filesystem I/O.

A local build, worker capability probe, and the checks used in CI are documented in the [contributor guide](CONTRIBUTING.md).

## Architecture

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

详细说明见[架构文档](docs/architecture.md)。
