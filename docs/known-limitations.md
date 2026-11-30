# V0.4.7 CLI v1 已知限制

- 发布目标为 glibc 64 位 Linux x86_64/aarch64；不支持 32 位 ARM、musl Linux、macOS
  或 Windows。
- worker 使用发布包内固定的 CPython 3.10.20；安装不使用宿主 Python。
- Registry v2 只创建或重开当前精确格式，不迁移旧开发版本的数据或 nested 配置。
  未知/旧 fingerprint、错误版本、空文件或损坏数据库零修改拒绝。当前数据的重启、
  断点恢复、同版本重装和备份恢复继续支持。
- 位置查询只提供 Unicode 规范化后的名称子串与结构化 ID/远端引用并集，不实现 glob、
  正则、编辑距离、搜索分数、highlight、最佳候选或 exact-first fallback。
- 完整 ID 的 ULID 后缀为 26 位；短 selector 只接受前 12..25 位。短值只在当前 Registry
  快照中解析，不是持久化身份；Registry 增长后可能从唯一变为多匹配。自动化必须保存
  JSON/JSONL 返回的完整 ID。
- 同一 daemon 默认最多同时执行 5 个 pull task，可通过 `pull_concurrency`
  调整；import task 不设数量上限。ModelShip 不提供带宽、CPU、内存或磁盘 I/O 限速，
  大量并发 import 可能耗尽主机资源。
- daemon 由 CLI 按需启动，不安装 systemd user service 或宿主机开机自启。`server` 命令只管理
  同一 daemon 内的 HTTPS listener，不启动第二个 daemon。
- 环境变量 Token 在 daemon 启动时继承；修改已运行 daemon 的环境不受支持。
- 来源不提供文件总大小时，进度只显示已下载字节和速度，不推测百分比或 ETA。
- 来源回退只发生在未明确来源且错误符合回退策略时。认证、许可、限流、完整性和
  本地文件系统错误不回退。
- ModelScope 和 Hugging Face 的限流、许可、地区网络和上游 API 变化不由 ModelShip
  控制。
- 存储根必须位于支持 Linux 原子 rename 的文件系统；原子替换还要求
  `RENAME_EXCHANGE`，不提供非原子降级。
- Registry 是单机 SQLite，不能由多台主机共享写入。HTTPS listener 公开签名 info、auth
  和受限只读 catalog，不公开模型路径、存储根、Web UI 或文件内容；通配 bind 地址也不会
  自动发现公网/NAT endpoint。
- 本地 import 每次都读取全部文件并计算 SHA-256；大模型会产生与模型大小相当的
  顺序读取。
- copy import 可让多个逻辑名称共享同一内容寻址物理对象；remove 不做引用计数回收，当前
  版本不提供共享对象 GC 或 orphan 清理。`task --delete` 和 staging GC 也不会删除
  `local/<digest>` managed object。
- 原地 import 不持续监控外部目录后续变化。递归 import 依赖 `.modelship-model` 或
  常见模型配置/权重扩展名，特殊布局应逐个导入。
- `modelship remove` 只注销登记，不删除模型文件、staging 或历史任务。单项
  `modelship task ... --delete` 仅清理 `failed`/`canceled` task 及其可证明独占的 staging；
  自动 GC 只回收超过 7 天且不可重试的已知 staging。两者都不删除 ready 最终目录、external
  source、仍有引用的共享 staging、managed object、未知目录或旧 `.modelship-staging`。
- V0.4.7 实现从已登录 ModelShip pull，以及向已登录接收端 push/upload/receive；不实现
  `node`、远程删除、任意 URL 代下载、remote shell、模型部署或推理服务。远程 pull 不接受
  任意 URL 作为文件源；push 也不能指定接收端路径，接收端始终使用自己的 storage root。
- 单个远程模型最多 100,000 个普通文件；manifest 每页最多 256 项且编码后最多 256 KiB。
  download 按 manifest 顺序流式传输，只支持与强 SHA-256 ETag 一致的单一 Range，不支持多
  Range 或压缩传输。upload 同样严格顺序，单 chunk 最大 8 MiB、单流复制缓冲最大 256 KiB，
  不提供单任务并行分块。连续 60 秒无字节进展会超时，但不设置单文件或整模型总时限。
- upload、receive、download、export stream、export preparation、SHA-256 与每 peer 数据流使用
  固定首版并发上限，不提供调优命令。每 daemon 四类网络数据流各 2 路、每 peer 各 1 路；
  数据面满载不会借用普通或保留 revoke 控制槽，任务可能在独立队列中等待。
- 未完成远程 operation 每 home 最多 128 个、每 peer 最多 16 个；每 operation 最多 1 TiB，
  每 home 远程 staging 合计最多 4 TiB，并为 payload/metadata 文件系统保留至少 1 GiB。
  完成 commit receipt 持久保留且不设累计条数上限；当前版本不提供回执压缩或清理命令。
- 不支持 TLS 终止代理、跳过 TLS/节点证明、自动 endpoint failover、DNS/端口发现或 HTTP
  重定向。域名可直连或经过 TCP/TLS 透传；endpoint 失败时必须显式修复或 `remote set-url`。
- 不发布官方容器镜像。Docker/Compose 示例要求用户构建含当前 Linux 发布包的镜像，固定
  容器端口并同时持久挂载 ModelShip home 与 storage；随机端口不能自动改变宿主映射。
- 会话固定 30 天；不提供账号、组、RBAC 或细粒度 catalog 授权。bootstrap key rotation 会
  使该服务端旧 generation 的全部会话失效。
- 认证 challenge 缓存、登录速率、连接、TLS 握手和控制请求使用固定首版上限，不提供调优
  命令。远程文本列表会遍历全部页，JSON 默认每页 100 条，单页最多 256 条。
- 进度动态区不显示全部文件；完整清单请用 `modelship show --task-id <ID>` 或 JSON。
- 窗口缩放会保留一份旧进度快照，再按新尺寸原地刷新，避免自动折行后误擦终端历史。
  小于 40 列/6 行或尺寸未知时使用纯文本摘要。此优化不改变 IPC 的 1 MiB frame 上限。

- 默认 peer 来源按完整 node ID 绑定，需要有效本地登录。手工 YAML 不接受 alias，使用
  `config --sources` 完成规范化。peer 的显式版本须为远端已冻结 revision；不自动解析 Hub 分支
  名称。会话失效/网络错误停止默认解析；只有模型/版本缺失才回退。

- push 百分比按接收端持久确认推进，通常按分块跳变；有效速率包含哈希和持久化等待，
  不代表网卡瞬时带宽。上传 100% 后仍等待接收端校验及提交，不提供远端校验百分比。
- 上传快照可能只含文件清单的一页；总体字节和文件确认数仍为全局指标。当前文件不在页中
  时只显示路径；当前文件页与任务详情使用 `modelship show --task-id <ID>`。
