# Core 架构

图依据当前仓库代码和部署配置。区域拓扑表示受支持的部署形态，生产启用状态由实际发布记录和探针确认。

总览图见 [README 的架构章节](../README.md#architecture)。

## 请求和恢复路径

- **接收与执行。** Gateway 提交 scrape、crawl、batch 或 map。Admit 校验来源和请求参数，把工作写入区域 TiKV。Fetch 按 lane 心跳、申请分区并按空闲槽位领取。分页和 SSE 读取持久化结果及事件。Browser Fetch 可预热常驻 Chromium，复用进程的无会话抓取使用独立上下文，页面结束后销毁该上下文。
- **同步单页。** 配置了私有端点时，Admit 可主动唤醒 HTTP 或 Browser Fetch。直返仅适用于通过策略、计费和租约校验且满足体积及产物限制的页面，两条 lane 均可交付。Admit 在调用方时限内保持等待，Fetch 并行推进持久化发布。直返不可用时，Gateway 按同一任务 ID 读回持久化结果。流式调用可先收到预览，完成事件由持久化发布给出。[抓取语义](crawling-semantics.md#synchronous-page-latency)
- **提交与重投。** 投递 token 随重领变化。续租、确认、结果发布以及 HTTP → Browser 移交都需要当前租约。进程退出后由同区域副本接手，旧 token 失效。region~UUID 固定任务归属，历史无前缀 ID 归 Tokyo。发布者请求预算在区域内由 HTTP 和 Browser 共享，跨区使用明确分配。
- **输出与审计。** 来源和保留策略决定正文、产物和投影的保存方式。TiKV 持久化状态和对象引用，S3 保存被授权的对象，Admit 按需读取。启用签名时，隔离进程验证投递并调用 KMS，通过 TiKV 记录审计事件并在 S3 存档授权后放行。启用审计锚定时，通过 TiKV 租约选出执行者并提交 RFC 3161 时间戳。
- **运行边界。** Core 的直接网络和文件载荷走 io_uring，包括 DNS、HTTP/1.1、HTTP/2 和 Chromium 启动文件与管道。Tokio 用于编排、有界通道和计时，同时承载已记录的第三方客户端。TiKV、S3、CDP、内部 RPC、Webhook 的上游客户端传输按 I/O 合约排除。Chromium 的站点网络属于它自己的进程。配置启用的文档解析与 LLM 连接复用 Core 的 ring HTTP 客户端。
- **部署与就绪。** Admit、HTTP Fetch、Browser Fetch 和隔离签名进程按职责部署。部署文档记录 Tokyo 应用服务运行在原生 systemd 单元，区域 Terraform 容器模板共享同一任务契约。监管进程可替换或回滚本地实例，任务留在区域数据面。目标运行环境必须通过强制 ring 探针以及对应的协议、取消、fencing 和 failover 验证。[AWS 部署说明](../deploy/aws/README.md)

源码入口包括 [CLI](../crates/cli/src/main.rs)、[Admit 与 Fetch](../crates/server/src/service.rs)、[内部 HTTP](../crates/server/src/internal.rs)、[io_uring reactor](../crates/fetch-uring/src/engine.rs)、[内容处理](../crates/core/src/pipeline.rs) 和 [区域数据面](../crates/control/src/tikv.rs)。部署说明见 [区域拓扑](../deploy/aws/regional/README.md) 和 [原生发布](../deploy/aws/fast-release/README.md)，边界见 [I/O 合约](io-migration.md) 和 [请求签名](request-signing.md)。
