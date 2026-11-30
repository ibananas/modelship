# ModelShip

ModelShip 是一个面向 Linux AI Infra 场景的轻量模型下载与本地管理工具。V0.4.7 支持从
ModelScope 和 Hugging Face 拉取模型、导入已有本地模型目录、注销本地登记、清理失败或取消
任务的 staging，并可在同一 daemon 中启动 HTTPS 服务，完成多机登录、注销、peer/endpoint
管理、远程目录查询、经过校验的远程 pull，以及带持久提交回执的 push/receive；SQLite
Registry 记录来源、revision、任务状态、文件清单、本地路径、持久化节点身份和独立会话。

[English](README.en.md)

## 安装

从本仓库的 [Releases](https://github.com/ibananas/modelship/releases) 页面下载对应架构的安装包和同次发布的 `SHA256SUMS`。
下载后按下面的步骤校验并安装。GitHub 自动生成的 Source code 归档不包含预编译程序。

V0.4.7 发布包支持采用 glibc 的 64 位 Linux x86_64 与 aarch64。每个架构的包都内置经过摘要校验的 Python 3.10 runtime 和全部锁定 wheel；安装时不需要宿主机安装 Python，也不访问 PyPI。安装器会先校验包清单、架构和最低 glibc 版本，再安装到独立目录。

```bash
sha256sum -c SHA256SUMS
PACKAGE=modelship-0.4.7-linux-$(uname -m)
tar -xzf "$PACKAGE.tar.gz"
cd "$PACKAGE"
./install.sh
```

默认安装到 `~/.local`。指定其他位置：

```bash
./install.sh --prefix /opt/modelship
```

若安装目录尚未在 `PATH` 中，安装器会识别当前登录 shell 并更新用户配置文件；新终端可直接运行 `modelship`。使用 `--no-path-update` 可关闭此行为。

完整前置条件、重装和卸载说明见 [安装文档](docs/installation.md)。

当前版本以首次使用为基线：空 home 一次创建当前 Registry；仅接受当前配置和 IPC v8，
不迁移旧开发版本的数据或配置。当前程序创建的模型、任务、断点、回执、身份和会话继续
支持重启、同版本重装及备份恢复。不匹配数据库零修改拒绝。机器输出使用 output v2，
`model_list` 使用 schema v3。

## 快速开始

```bash
modelship config --storage /models
modelship config --sources modelscope,huggingface
modelship config --pull-concurrency 5
modelship pull Qwen/Qwen3.6-27B
modelship list
```

成功登录 peer 后，会自动追加到默认 `sources` 末尾；重复登录不重复添加，注销后移除。
可用 `modelship config --sources gpu-19,modelscope,huggingface` 调整默认拉取顺序。
配置按 node ID 绑定，改别名不影响来源。只有模型/版本缺失才尝试下一个来源；显式 `--remote`
只使用指定服务。`config --reset sources` 恢复两个 Hub，push 仍需明确接收端。
配置 JSON 使用 schema v3，peer 为完整 node ID；[脚本适配说明](docs/commands.md#json-配置输出)。

`pull` 总是先创建由 daemon 执行的后台任务，CLI 默认继续跟随并显示进度。按 `Ctrl+C` 只会脱离显示，下载仍会继续；取消任务必须显式执行：

同一 daemon 默认最多同时执行 5 个 pull task，可用
`modelship config --pull-concurrency <COUNT>` 调整。ModelShip 不对单任务带宽或来源 SDK
内部文件并发另行限速。import task 不设 daemon 级并发数量上限，不会因 pull 槽已满而排队。

```bash
modelship task <QUERY> --cancel
```

创建任务后立即返回：

```bash
modelship pull Qwen/Qwen3.6-27B --background
modelship task <QUERY> --watch
```

下载进度显示总体字节、速度和 ETA，并最多展示 5 个活动或异常文件，动态区最多 8 行；待下载、完成和缓存命中收进数量摘要。文件名列按可见路径紧凑对齐，数值刷新保持列宽稳定；窗口较小时自动减少明细，长路径按终端宽度省略。`task --watch`、`task --retry` 和 `import --copy` 使用同一套展示；复制导入显示总体进度和当前文件。下载结束后切换为单行 `⠋ storing`，随后显示校验进度，最终只输出一次汇总。非交互日志按至少 5 个百分点或满 10 秒的新变化输出摘要，异常及时报告。

指定来源、保存根目录或 revision：

```bash
modelship pull Qwen/Qwen3.6-27B --remote modelscope
modelship pull Qwen/Qwen3.6-27B --remote huggingface
modelship pull Qwen/Qwen3.6-27B --to ./my-models
modelship pull Qwen/Qwen3.6-27B@main
```

`--remote` 统一表示本次操作连接的远端服务，pull 从该服务拉取，push 向该服务推送。
pull 的 `modelscope`、`huggingface` 是精确小写内置名，无需 ModelShip login，沿用 SDK/token
凭证。显式来源失败不会回退。旧 `huggingface:Qwen/Qwen3.6-27B` 等来源前缀写法保留，
但不能与显式 Hub `--remote` 同用，同值也拒绝。未指定来源时按配置的来源顺序尝试，
认证、许可、完整性或本地磁盘错误不会静默切换来源。

## 导入已有模型

手动下载的模型目录可以原地登记，不会复制大文件。模型名默认取目录名，来源为 `local`。导入请求会先创建持久化后台任务，再根据排序后的文件清单和逐文件 SHA-256 计算内容版本：

```bash
modelship import /model_path/Qwen/Qwen3.6-27B
modelship import /model_path/Qwen --recursive
modelship import /model_path/Qwen/Qwen3.6-27B --background
```

默认 CLI 会跟随后台校验进度，`--background` 在任务持久化后立即返回；daemon 重启后会恢复未完成任务。校验期间 revision 显示为 `calculating`。完成后 `REVISION` 是完整内容 SHA-256 的前 40 位 commit ID，完整 64 位摘要由 Registry 保存并通过 `modelship show` 和 JSON 输出。`--recursive` 会递归发现包含常见权重文件的模型根目录，并在发现后停止扫描其内部子目录。使用 `--name` 可覆盖单模型名称，支持 `/`、`@`、`:`、中文和可见 emoji 等无空白可见 UTF-8；使用 `--label` 可附加人工标签。

pull 和 import 进入 `verifying` 后都显示统一的任务级校验进度，包括已校验字节、文件数量和当前文件；百分比按字节计算。校验读盘结束、正在提交 Registry 时显示 `verifying (finalizing)`。

复制到已配置的存储根管理，而不是原地登记：

```bash
modelship import /model_path/Qwen/Qwen3.6-27B --copy
```

复制 import 的最终路径固定为 `<storage-root>/local/<64位内容摘要>/`，名称不参与路径计算；
同一存储根内的相同内容可由不同名称共享物理对象。重复导入相同内容会重新校验但保持同一
内容 commit。原地目录内容变化后重新登记需要 `--replace`。导入拒绝符号链接、特殊文件以及
扫描期间发生变化的文件。

## 查询与恢复

```bash
modelship list [QUERY]
modelship list --name Qwen/Qwen3.6-27B --source local
modelship list --state pending
modelship list --state missing
modelship list --state all
modelship show <MODEL-or-MODEL-ID-or-TASK-ID>
modelship show --name Qwen/Qwen3.6-27B --source huggingface
modelship show --model-id <MODEL-ID-OR-SHORT-ID>
modelship show --task-id <TASK-ID-OR-SHORT-ID>
modelship remove <MODEL-or-MODEL-ID> --yes
modelship task
modelship task <QUERY> --retry
modelship task <QUERY> --retry --fresh
modelship task --task-id <TASK-ID-OR-SHORT-ID> --retry
modelship task --task-id <TASK-ID-OR-SHORT-ID> --delete --dry-run --yes
modelship task --task-id <TASK-ID-OR-SHORT-ID> --delete --yes
```

ModelScope 普通 retry 会继续 SDK 保留的 `.incomplete` 临时文件；`--fresh` 会先清理旧
staging 再重新下载。两种方式都只有在 manifest 目标完整落盘后才进入校验。

`modelship list` 的 `STATE` 只表示模型可用性：`ready` 表示已有可用快照，`pending` 表示
尚无可用快照且获取任务仍在执行，`missing` 表示首次获取失败或取消。任务的精确状态
通过 `modelship task`、`modelship task <QUERY> --watch` 或
`modelship show --task-id <FULL-TASK-ID>` 查看。

这里的远端 `MODEL` 是 `[modelscope:|huggingface:]namespace/repository[@revision]`。位置 QUERY/TARGET
会同时执行 Unicode NFKC casefold 名称包含、远端引用、model ID 和 task ID 解释器，并合并
local、ModelScope、Hugging Face 的所有命中；精确同名和 ID 形态都没有静默优先级。
`--name [--source]`、`--model-id` 和
`--task-id` 可按名称或资源类型缩小解释范围。显式 ID option 与位置 TARGET 一样接受完整
ID 或合法短 selector。`MODEL-ID` 使用 `mdl_` 前缀，所有任务统一使用 `tsk_`
前缀；完整 ID 的 ULID 部分为 26 位，短 ID 保留前 12 至 25 位。人类可读文本使用当前最短
唯一 ID，发生前缀碰撞时会自动延长；JSON/JSONL 仍使用完整 ID，自动化流程应保存完整 ID。
人类文本中的完整时间使用客户端本地时区和 `YYYY-MM-DD HH:mm:ss.SSS` 格式，JSON/JSONL
时间仍为 UTC RFC 3339。

执行 `show`、`remove` 或任务单对象操作时，唯一候选会直接执行；多个候选仅在非 JSON 且
stdin、stderr 都是 TTY 时显示编号菜单，选中后使用完整 ID。非 TTY 或 JSON 返回包含精确
候选与替代命令的 `TARGET_AMBIGUOUS`，不会静默选择。CI 即使连接 TTY 也不进入菜单。
短 ID 只用于当次解析；自动化和历史任务引用应保存 JSON/JSONL 返回的完整 ID。

重复 pull 已验证快照会直接复用，不创建新任务；`--replace` 只有在新快照验证并原子提交成功后才替换旧快照。

`modelship remove` 只注销 Registry 中的活动登记，不删除 `final_path`、权重文件或任务历史。
它先解析或选择登记、展示计划，再要求确认；`--yes` 只跳过最终确认，不代替多候选选择。
`--all-revisions` 按 local/ModelScope/Hugging Face 来源组选择，不会隐式跨组；可用
`--name ... --source ...` 明确限定。活动任务必须先完成或取消；非交互注销使用 `--yes`。

`task --delete` 只接受无 child 的 `failed`/`canceled` task。它先预览计划，再删除 task 历史和
可证明由该任务独占的 `.modelship-staging-v1/<staging_key>`；不会删除 ready 最终目录、
external import 源或 `local/<digest>` managed object。TTY 只接受完整小写 `yes`；TTY、非
TTY、JSON 和 CI 都接受唯一短 task ID，非交互模式仍必须使用 `--yes`（包括 `--dry-run`）。
解析后计划、提交和输出只使用完整 task ID。daemon 还会每 6 小时扫描一次，
自动回收超过 7 天、不可重试且通过相同安全检查的 staging，同时保留 task 历史。

## HTTPS 服务与远程传输

```bash
modelship server start
modelship server status --json
modelship server stop
modelship server key rotate
modelship login models.example.com:42137 --alias gpu-b --key-file ./server-key --fingerprint <SPKI_SHA256>
modelship remote list
modelship remote show gpu-b
modelship list --remote gpu-b
modelship show --remote gpu-b --model-id <REMOTE_MODEL_ID_OR_SHORT_ID>
modelship pull Qwen/Qwen3.6-27B --remote gpu-b
modelship pull gpu-b:Qwen/Qwen3.6-27B
modelship push Qwen/Qwen3.6-27B --remote gpu-b
modelship push --model-id <LOCAL_MODEL_ID_OR_SHORT_ID> --remote gpu-b
modelship push --model-id <LOCAL_MODEL_ID_OR_SHORT_ID> gpu-b
modelship logout gpu-b
```

push 支持 `MODEL_TARGET --remote REMOTE` 和 `--model-id ID --remote REMOTE`。
原有位置 REMOTE 写法继续可用；不能同时指定位置 REMOTE 和 `--remote`。
接收端须为 ModelShip peer；`modelscope`、`huggingface` 当前不支持 push，提交前即返回参数错误。

首次省略端口时由操作系统分配随机端口，后续省略时复用上次成功端口；显式 `--port 0`
会在服务停止时重新选择端口。默认绑定 `0.0.0.0`，可用 `--host` 指定地址。普通 start
返回后 listener 在 daemon 中持续运行；`--foreground` 持有单一租约，适合容器或 supervisor，
租约关闭或收到 SIGINT/SIGTERM 后停止 listener。已运行服务只接受完全一致的幂等 start，
改变端口、key、TLS 或 foreground 模式必须先 stop。

首次启动生成并持久化 Ed25519 节点身份、bootstrap key 和自签 TLS 证书；也可成对提供
`--tls-cert/--tls-key`。`server key show` 只允许本地完整 TTY 且不支持 `--json`；自动化使用
受保护的 key file。V0.4.7 的 HTTPS 服务开放带节点签名证明的 info、auth、只读 catalog、
export、download 和 upload。
自签证书首次登录必须核对并传入 `--fingerprint`（交互式终端可确认提示），私有 CA 使用
`--ca-file`，正常公共 PKI 可直接验证；非交互登录必须通过 `--key-file` 或 `--key-stdin`
提供 bootstrap key。会话按客户端节点隔离并在 30 天后过期，`server key rotate` 会使旧
generation 的会话失效。

`remote alias`、`remote set-url` 管理本地别名和已验证 HTTPS endpoint。`list --remote`
查询远端只读目录，`list --from` 过滤本地登记的 ModelShip 来源，SOURCE 优先显示当前别名，
离线和 logout 后仍保留历史来源。peer pull 可使用显式 `--remote`，也可使用
`REMOTE:MODEL_TARGET` 简写；例如 `modelship pull gpu-19:Fun-ASR-Nano-2512`。
REMOTE 是已登录 alias 或完整 node ID，MODEL_TARGET 支持单段/两段名称、完整模型 ID 或
`NAME@<64位内容摘要>`，与显式 peer 共用解析。旧的斜杠简写不再兼容，
域名或 `host:port` 请通过 `--remote` 指定。它先创建持久任务，
再由服务端异步准备有界分页 manifest；文件通过独立流式 transport 顺序下载，使用强
SHA-256 ETag 与 Range 续传，每次重新连接都会重新验证 TLS/SPKI 和 session。客户端逐文件
校验 SHA-256 和整模型摘要，只在全部验证成功后发布到
`<storage-root>/local/<64位内容摘要>/`。相同内容在同一存储根复用物理对象，SOURCE 与
`remote_origin` 分别保存直接 peer 和服务端原始来源。
显式 peer 下的 `modelscope:` 等字样仍属于远端模型名称；`https://modelscope` 等 endpoint
也仍按 peer 处理，不触发 Hub 路由。`list --from` 继续只筛选本地来源，pull 不增加 `--from`。

push 只要求接收端 listener 可达，发送端不需要 listener。A 持久化 push task 后按分页 manifest
和最多 8 MiB 的顺序 chunk 上传；B 只确认已经同步到磁盘并写入 Registry 的 durable offset，
逐文件和整模型校验后才创建完成的 receive task 与 ready 登记。成功输出不可变
`transfer_receipt`。push 不改变源模型的来源或 latest acquisition，也不能指定 B 的任意路径。


push 显示接收端已确认的字节、有效速率、上传 ETA 和文件确认数。准备导出与等待接收端提交
分别显示动态阶段提示；上传 100% 后仍需等待提交回执。断点已有字节计入进度，但不计入本轮
速率。上传明细最多 5 行，分页外当前文件只显示路径；10 秒无新增确认时隐藏旧速率和 ETA。

远程 pull 和 push 都接入现有 `task --watch/--cancel/--retry`。普通 push retry 先查询原
operation 的 commit receipt，再复用已确认 offset；`--fresh` 仅在 commit 前从零重建接收
staging。commit 响应丢失返回 `REMOTE_COMMIT_UNKNOWN`，不会假定失败后重复发布。logout、
key rotation、server stop 或任务取消与 commit 决定按持久边界收敛，未验证内容不会成为
ready。离线 logout 会立即删除本地 access token，只保留 revoke-only 凭证并返回 pending。
V0.4.7 不支持 TLS 终止代理、自动 endpoint failover、`node` 或远程删除。

## 运维入口

生产使用前先阅读 [故障恢复](docs/recovery.md) 中的静止备份与干净恢复流程。备份必须同时
覆盖 ModelShip home、SQLite `registry-v2.db` 和配置指向的 storage root；恢复后要复核
node ID、TLS SPKI、key generation、模型、peer、提交回执和私有权限，不能只复制数据库。

[凭证与安全](docs/credentials-and-security.md) 给出 bootstrap key 与 TLS 证书分别轮换后的
验证步骤，以及离线 `logout` 返回 pending 时的处置。域名可直接作为 REMOTE；四层代理只能
做 TCP/TLS 透传并保留端到端证书/SPKI，不能终止 TLS 后重签。固定端口、home/storage
双挂载的 Docker/Compose 示例见 [安装文档](docs/installation.md)；仓库不提供官方镜像，
示例要求用户指定包含当前 ModelShip 安装的镜像。

远程 staging、固定配额和可用清理入口见 [故障恢复](docs/recovery.md) 与
[已知限制](docs/known-limitations.md)。自动化迁移应按 `type` 选择 schema，并参考
[命令文档](docs/commands.md) 的 jq/JSONL 示例；不要解析人类可读文本。

## 文档

- [命令参考](docs/commands.md)
- [凭证与安全](docs/credentials-and-security.md)
- [故障恢复](docs/recovery.md)
- [已知限制](docs/known-limitations.md)
- [V0.4.7 发布说明](docs/release-notes-v0.4.7.md)

V0.4.7 包含 peer 单段模型名称解析和 push 上传进度显示，并延续统一 `--remote`、
登录联动默认来源、peer 冒号简写和接收端 durable offset 修复。
配置 JSON 升为 v3，本地 IPC 升为 v8；CLI 和 daemon 需同步更新并重启。
首次使用和当前数据恢复基线保持不变，继续提供多节点故障/资源/安全验证及备份、透传和容器说明。
它不包含 `node`、远程删除、ready 模型文件或 managed object 清理、部署或 Web UI。

## 开发验证

开发环境、提交范围与贡献流程见 [贡献指南](CONTRIBUTING.md)，漏洞报告方式见
[安全政策](SECURITY.md)。以下命令在 Linux 验证主机或 CI 执行；安装包构建与安装验收
见 [打包文档](packaging/README.md)。

Rust、Python 和 E2E 验收：

```bash
make python-install
make check
```

`make check` 的 Rust 覆盖率门禁需要先安装 `llvm-tools-preview` 和 `cargo-llvm-cov`：

```bash
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --version 0.8.7 --locked
```

在 Linux x86_64 或 aarch64 构建机上生成当前架构的发布候选包并执行安装验收：

```bash
make release
make install-e2e
```

也可以显式传入与构建机一致的 Rust target：

```bash
make release TARGET=aarch64-unknown-linux-gnu
```

发布脚本只打包原生目标，以便执行并校验产物。面向通用 ARM64 Linux 发布时，应在所支持的最低 glibc 基线环境中构建。

`make release` 会下载固定版本且带 SHA-256 校验的可重定位 Python runtime，并用它为当前架构构建 wheelhouse。也可以传入已下载的官方 runtime：

```bash
make release PYTHON_RUNTIME_ARCHIVE=/path/to/cpython-3.10.20-runtime.tar.gz
```

发布包构建阶段需要取得这些材料；最终用户执行 `install.sh` 时完全离线。安装完成后，实际拉取模型仍需要访问所选模型源。

项目采用 Apache-2.0 许可证。
