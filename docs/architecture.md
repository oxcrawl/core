# 架构总览

本仓库（`core`）包含同一套 Rust Workspace 构建出的两种运行形态：

1. **本机 / LAN 形态（`oxcrawl-local`）**：单进程运行，面向个人终端、AI 助手（MCP）与局域网共享部署，不依赖 TiKV、S3、Redis 或外部账号体系。
2. **区域分布式形态（`oxcrawl-worker`）**：面向云端区域集群部署，同一二进制通过 `OXCRAWL_ROLE` 拆分为 `admit` 与 `fetch` 两种角色，以区域 TiKV 为分布式任务状态真相源、区域 S3 为留存对象存储，并严格执行 `compio` 编排 + `io_uring` 核心 I/O + 受控 Tokio Island 边界（见 [`AGENTS.md`](../AGENTS.md) 与 [`scripts/io-contract.json`](../scripts/io-contract.json)）。

---

## 1. 系统总览（双运行形态与外部边界）

```mermaid
flowchart TB
  subgraph LocalPath["本机 / LAN 运行形态 (oxcrawl-local)"]
    direction LR
    ai["AI 助手 / CLI\n(stdio MCP, /mcp, fetch, crawl)"]
    localBin["oxcrawl-local\n(单进程 / Unix 常驻进程)"]
    localDisk["本机目录\n(Unix socket, pid, 临时浏览器 profile)"]
    localChrome["本机 Chromium\n(可选 browser 模式)"]
    ai --> localBin
    localBin --> localDisk
    localBin --> localChrome
  end

  subgraph RegionalPath["区域分布式运行形态 (oxcrawl-worker)"]
    direction TB
    caller["上游 Gateway / 内部调用方"]
    admit["oxcrawl-worker\n(OXCRAWL_ROLE=admit)"]
    fetch["oxcrawl-worker\n(OXCRAWL_ROLE=fetch)"]
    signer["oxcrawl-worker\n(signing-broker / native-s3-credentials)"]

    subgraph ExternalServices["独立运维外部服务"]
      tikv["区域 TiKV / PD\n(256 分区 Frontier, 租约与结果真相源)"]
      s3["区域 S3\n(留存页面与制品 BlobStore)"]
      redis["Redis\n(可选共享 robots.txt 缓存)"]
      workerChrome["Chromium 进程池\n(CDP WebSocket)"]
    end

    caller -->|"内部 HTTP API"| admit
    admit <-->|"写入任务 / 读取结果"| tikv
    fetch <-->|"认领分区 / 续约 / 原子发布"| tikv
    fetch -->|"可选留存制品"| s3
    fetch <-->|"可选 robots 缓存"| redis
    fetch -->|"Web Bot Auth 签名"| signer
    fetch -->|"CDP 渲染"| workerChrome
  end

  site["公开目标站点 (Publisher Site)"]
  localBin -->|"compio HTTP/TLS"| site
  localChrome -->|"浏览器加载"| site
  fetch -->|"io_uring HTTP/1.1 & H2"| site
  workerChrome -->|"浏览器加载"| site
```

---

## 2. `oxcrawl-local` 本机 / LAN 架构

`oxcrawl-local`（源码入口：[`crates/local/src/main.rs`](../crates/local/src/main.rs)、[`crates/local/src/lib.rs`](../crates/local/src/lib.rs)）将公开网页转换为 Markdown，不连接 TiKV、S3 或区域控制面，也不执行请求签名、单域名限速或 `robots.txt` 拉取：

- **调用入口**：
  - CLI：`oxcrawl-local fetch`（单 URL 输出 Markdown，多 URL 或 `--json` 输出 JSON 数组）、`crawl`（按同主机链接与 `sitemap.xml` 抓取，逐页输出 JSON）、`status` / `stop` / `bench`。
  - MCP：无参数启动 stdio MCP，或通过 `--listen` 启动 Streamable HTTP MCP（`/mcp`，非 loopback 地址必须配置 `--token` 或 `OXCRAWL_LOCAL_TOKEN`），暴露 `fetch_page`、`fetch_pages` 与 `crawl_site`。
- **常驻复用与并发边界**：
  - Unix 平台下，`fetch` / `crawl` 首次启动后台 `resident` 进程，后续调用经 Unix domain socket 复用连接与引擎；Windows 在调用进程内直接抓取；MCP 模式在 MCP 进程内持有引擎。
  - 单进程并发上限为 `LOCAL_IN_FLIGHT = 256`，单批 URL 上限为 `MAX_LOCAL_URLS = 1024`。
- **跨平台网络与渲染**：
  - 网络层统一走 `compio`（Linux 优先 `io_uring`，内核受限时回退 `polling`；macOS 使用 `kqueue`；Windows 使用 `IOCP`）+ `rustls`。
  - `fetch_mode=browser` 通过 `tokio-tungstenite` CDP 驱动本机 Chromium，每页使用独立临时 user-data 目录并在完成后清理（LAN 容器镜像将 `XDG_RUNTIME_DIR` 与 `TMPDIR` 统一放在 `/var/lib/oxcrawl` 挂载卷中）。

```mermaid
flowchart LR
  subgraph Clients["本机 / LAN 调用方"]
    cliUser["终端 CLI\n(fetch / crawl / status / stop)"]
    mcpStdio["本地 AI 工具\n(stdio MCP)"]
    mcpHttp["LAN / 远程 AI 工具\n(Streamable HTTP /mcp + Token)"]
  end

  subgraph LocalProc["oxcrawl-local 进程"]
    direction TB
    router["CLI / MCP 路由\n(fetch_page, fetch_pages, crawl_site)"]
    resident["Unix 常驻进程桥接\n(resident.rs: Unix Socket + PID)"]
    crawlCoord["抓取调度\n(crawl.rs: 同主机链接 + sitemap.xml\n并发 <= 256, 批次 <= 1024)"]
    httpFetch["compio HTTP/TLS 客户端\n(io_uring / polling / kqueue / IOCP)"]
    browserFetch["本机浏览器驱动\n(browser.rs: CDP WebSocket)"]
    htmlConv["oxcrawl-html\n(HTML 清洗与 Markdown 转换)"]

    router --> resident
    resident --> crawlCoord
    router --> crawlCoord
    crawlCoord --> httpFetch
    crawlCoord --> browserFetch
    httpFetch --> htmlConv
    browserFetch --> htmlConv
  end

  localFs["本机目录\n(XDG_RUNTIME_DIR / TMPDIR / /var/lib/oxcrawl)"]
  chromium["本机 Chromium"]
  target["公开目标站点"]

  cliUser --> router
  mcpStdio --> router
  mcpHttp --> router
  resident -.-> localFs
  browserFetch -.-> localFs
  browserFetch --> chromium
  httpFetch --> target
  chromium --> target
```

---

## 3. `oxcrawl-worker` 区域分布式架构

### 3.1 Admit / Fetch 协同与租约防脑裂流程

`oxcrawl-worker`（源码入口：[`crates/cli/src/main.rs`](../crates/cli/src/main.rs)、[`crates/server/src/lib.rs`](../crates/server/src/lib.rs)）采用无状态可随时销毁的副本设计：

- **不可变区域契约**：区域标识（region）、256 个分区（`PARTITIONS = 256`）与协议版本在集群内固定；任务 ID 保留所属区域，不做跨区域自动重放。
- **租约与 Fencing**：每次投递生成唯一 `lease token`，所有续约、确认与终态发布均与 TiKV 状态变更原子校验，过期副本无法覆盖或重复发布结果。
- **专用辅助子命令**：`probe-io` / `probe-signing-io` / `probe-signing`（容器启动前能力探测）、`health`（基于 `io_uring` 的就绪探针）、`signing-broker`（隔离 KMS 签名代理）与 `native-s3-credentials`（本机回环 S3 凭证服务）。

```mermaid
sequenceDiagram
  participant Caller as Gateway / 调用方
  participant Admit as oxcrawl-worker (admit)
  participant TiKV as 区域 TiKV (256 分区)
  participant Fetch as oxcrawl-worker (fetch)
  participant Redis as Redis (可选 robots)
  participant Signer as Signing Broker (可选)
  participant Site as 目标站点 / Chromium
  participant S3 as 区域 S3 (可选留存)

  Caller->>Admit: 提交抓取 / 站点爬取任务
  Admit->>TiKV: 写入区域任务与分区 Frontier
  Fetch->>TiKV: 认领分区并获取唯一 Lease Token
  opt 启用 robots.txt 共享缓存
    Fetch->>Redis: 查询 / 写入 robots 缓存 (上限 8 并发 / 30 ms)
  end
  opt 启用 Web Bot Auth 签名
    Fetch->>Signer: 获取请求签名
  end
  Fetch->>Site: io_uring HTTP/1.1 & H2 抓取 或 CDP 渲染
  Fetch->>Fetch: SIMD 扫描 + HTML 清洗 + Markdown / 结构化提取
  opt 启用对象留存
    Fetch->>S3: 写入留存页面正文与制品
  end
  Fetch->>TiKV: 携带 Lease Token 原子发布终态结果
  Admit->>TiKV: 读取终态结果 / 进度
  Admit-->>Caller: 返回结果 (或通过 Webhook 回调)
```

### 3.2 执行模型与 I/O 边界

根据 [`AGENTS.md`](../AGENTS.md) 与 [`scripts/io-contract.json`](../scripts/io-contract.json)，Core 进程内部严格区分**编排层**、**核心自有 `io_uring` 层**、**有界 CPU 执行层**与**受控 Tokio Island 外部传输层**：

```mermaid
flowchart LR
  subgraph CoreProcess["oxcrawl-worker 进程边界"]
    direction TB
    orch["进程编排层 (oxcrawl-async)\ncompio: Admit/Fetch 调度, Timer, JoinSet, Signal\n可选 OXCRAWL_PIN_CORES=1"]

    subgraph OwnedIO["核心自有 I/O (强制 io_uring, 缺失即启动失败)"]
      uring["oxcrawl-fetch-uring\n直连 Socket, HTTP/1.1, H2, DNS Ring,\nWorker Ingress, Ring File, Browser Startup Probe"]
    end

    subgraph CpuPool["有界 CPU 执行器"]
      cpu["oxcrawl-core::cpu\noxcrawl-simd, oxcrawl-html, oxcrawl-extract"]
    end

    subgraph Island["受控 Tokio Island (oxcrawl_async::island, 外部依赖排除项)"]
      tikvC["tikv-client (TiKV/PD gRPC)"]
      s3C["object_store (S3 HTTP)"]
      redisC["redis (共享 robots, <=8 并发 / 30ms)"]
      cdpC["tokio-tungstenite (CDP WebSocket)"]
      hyperC["hyper-rustls (oxcrawl-wire / Webhook)"]
    end

    orch --> OwnedIO
    orch --> CpuPool
    orch --> Island
  end

  targetNet["目标站点 / DNS / Worker Ingress"]
  extTiKV["TiKV / PD"]
  extS3["S3"]
  extRedis["Redis"]
  extChrome["Chromium"]
  extHook["内部 RPC / Webhook 端点"]

  uring <--> targetNet
  tikvC <--> extTiKV
  s3C <--> extS3
  redisC <--> extRedis
  cdpC <--> extChrome
  hyperC <--> extHook
```

---

## 4. Workspace Crate 分层与依赖关系

本仓库 [`Cargo.toml`](../Cargo.toml) 共包含 17 个 Workspace Crate（其中 `oxcrawl-bench` 为基准测试工具集，不进入生产运行时）：

```mermaid
flowchart TB
  subgraph Entry["二进制入口层"]
    localCrate["oxcrawl-local\n(bin: oxcrawl-local)"]
    cliCrate["oxcrawl-cli\n(bin: oxcrawl-worker)"]
    benchCrate["oxcrawl-bench\n(基准与对比工具)"]
  end

  subgraph Service["服务与控制面层"]
    serverCrate["oxcrawl-server\n(Admit/Fetch HTTP 服务, 签名代理)"]
    controlCrate["oxcrawl-control\n(TiKV Frontier/租约, S3, Webhook)"]
    wireCrate["oxcrawl-wire\n(内部签名/控制面客户端)"]
    billingCrate["oxcrawl-billing\n(用量与计费记账)"]
  end

  subgraph Orchestration["组合根与爬取编排层"]
    runtimeCrate["oxcrawl\n(crates/runtime 组合根)"]
    scheduleCrate["oxcrawl-schedule\n(深度/自适应调度, Sitemap, 限速, robots)"]
    observeCrate["oxcrawl-observe\n(内存监控, Ring 采样, eBPF 探针)"]
  end

  subgraph Engine["抓取与内容处理层"]
    fetchUring["oxcrawl-fetch-uring\n(io_uring HTTP/1.1, H2, DNS, Ingress)"]
    fetchBrowser["oxcrawl-fetch-browser\n(Chromium 进程池与 CDP)"]
    extractCrate["oxcrawl-extract\n(结构化内容提取)"]
    htmlCrate["oxcrawl-html\n(编码检测, 清洗, Markdown 转换)"]
  end

  subgraph Foundation["基础底座层"]
    coreCrate["oxcrawl-core\n(领域模型, 策略, I/O 契约, Web Bot Auth)"]
    simdCrate["oxcrawl-simd\n(SIMD HTML/链接扫描)"]
    asyncCrate["oxcrawl-async\n(compio 编排 + Tokio Island)"]
  end

  localCrate --> htmlCrate
  localCrate --> coreCrate
  localCrate --> asyncCrate

  cliCrate --> serverCrate
  cliCrate --> runtimeCrate
  cliCrate --> controlCrate
  cliCrate --> asyncCrate

  benchCrate --> runtimeCrate
  benchCrate --> scheduleCrate
  benchCrate --> fetchUring
  benchCrate --> htmlCrate
  benchCrate --> simdCrate

  serverCrate --> runtimeCrate
  serverCrate --> controlCrate
  serverCrate --> wireCrate
  serverCrate --> fetchUring

  billingCrate --> controlCrate
  wireCrate --> controlCrate
  controlCrate --> fetchUring
  controlCrate --> coreCrate
  controlCrate --> asyncCrate

  runtimeCrate --> scheduleCrate
  runtimeCrate --> observeCrate
  runtimeCrate --> fetchUring
  runtimeCrate --> fetchBrowser
  runtimeCrate --> extractCrate
  runtimeCrate --> htmlCrate

  scheduleCrate --> simdCrate
  scheduleCrate --> coreCrate
  scheduleCrate --> asyncCrate

  observeCrate --> coreCrate
  observeCrate --> asyncCrate

  fetchBrowser --> fetchUring
  fetchBrowser --> coreCrate
  fetchBrowser --> asyncCrate

  fetchUring --> htmlCrate
  fetchUring --> simdCrate
  fetchUring --> coreCrate
  fetchUring --> asyncCrate

  extractCrate --> htmlCrate
  extractCrate --> coreCrate
  htmlCrate --> coreCrate
  coreCrate --> asyncCrate
```

### Crate 职责速查

| Crate | 目录 | 核心职责 |
| --- | --- | --- |
| `oxcrawl-local` | [`crates/local`](../crates/local) | 本机 / LAN 单进程二进制（CLI、stdio/HTTP MCP、Unix 常驻进程、本机浏览器与 `compio` 抓取） |
| `oxcrawl-cli` | [`crates/cli`](../crates/cli) | 区域 Worker 入口（`oxcrawl-worker`：`serve`、`probe-io`、`health`、`signing-broker`、`native-s3-credentials` 等） |
| `oxcrawl-server` | [`crates/server`](../crates/server) | Admit/Fetch 服务状态机、内部 HTTP API、分区唤醒、审计锚点、签名代理与本地 RPC |
| `oxcrawl-control` | [`crates/control`](../crates/control) | 区域共享状态抽象与实现（TiKV 256 分区 Frontier/租约/账本、S3 `BlobStore`、Webhook，开发测试用 `local` Postgres/内存适配器） |
| `oxcrawl-wire` | [`crates/wire`](../crates/wire) | 内部 HTTP/TLS 通信客户端（经 Tokio Island 上的 `hyper-rustls`） |
| `oxcrawl-billing` | [`crates/billing`](../crates/billing) | 面向控制面账本的用量统计与计费封装 |
| `oxcrawl` | [`crates/runtime`](../crates/runtime) | 核心抓取组合根（`Crawler`、文档管线、KMS 签名集成、LLM 提取与 S3 凭证刷新） |
| `oxcrawl-schedule` | [`crates/schedule`](../crates/schedule) | 深度/自适应爬取调度、Sitemap 种子发现、单域名限速与可选 Redis 共享 `robots.txt` 缓存 |
| `oxcrawl-observe` | [`crates/observe`](../crates/observe) | 内存压力监测、`io_uring` 采样与可选 eBPF 观测探针 |
| `oxcrawl-fetch-uring` | [`crates/fetch-uring`](../crates/fetch-uring) | Linux `io_uring` 引擎（能力探测、DNS Ring、HTTP/1.1、H2、kTLS、Worker Ingress、Ring 文件 I/O、PDF/浏览器启动门控） |
| `oxcrawl-fetch-browser` | [`crates/fetch-browser`](../crates/fetch-browser) | Chromium 进程池管理与 CDP WebSocket 页面渲染 |
| `oxcrawl-extract` | [`crates/extract`](../crates/extract) | 基于清洗后 HTML 的结构化信息提取 |
| `oxcrawl-html` | [`crates/html`](../crates/html) | 字符编码检测、HTML 过滤净化与 Markdown 转换 |
| `oxcrawl-core` | [`crates/core`](../crates/core) | 核心类型、管线抽象、I/O 策略校验、源站预算、Web Bot Auth 与有界 CPU 执行器 |
| `oxcrawl-simd` | [`crates/simd-scan`](../crates/simd-scan) | SIMD 加速字节流与早期链接扫描 |
| `oxcrawl-async` | [`crates/async-runtime`](../crates/async-runtime) | `compio` 编排门面、CPU 亲和性、`JoinSet` 与受控 Tokio Island |
| `oxcrawl-bench` | [`crates/bench`](../crates/bench) | 吞吐、延迟与提取质量基准对比二进制集合（非生产运行时依赖） |
