# CLI v1 命令参考

## 全局规则

```bash
modelship [--json]
modelship <COMMAND> [OPTIONS] [--json]
```

不带子命令时，`modelship` 显示 ready/active/failed 模型和任务概览。`--json`
可位于子命令前或后；非流式命令输出一个 JSON 文档，pull、import、watch 和前台
retry 输出每行可独立解析的 JSONL。机器输出固定包含完整 ID 和封闭的 `type` 字段；
`model_list` 使用 `schema_version: "3"`，`config` 使用 `schema_version: "3"`，其他文档
使用 output v2 的 `schema_version: "2"`。V0.3.14 的 output v1/model_list v2 不提供运行时
切换。

人类文本中的完整时间使用 CLI 客户端本地时区，格式固定为
`YYYY-MM-DD HH:mm:ss.SSS`；列表中的日期也先转换为本地时间再取日期。JSON/JSONL、
Registry 和 IPC 时间继续使用 UTC RFC 3339，不受客户端时区影响。

`--help` 和 `--version` 始终输出纯文本、退出 0，且不启动 daemon。

## 配置

```bash
modelship config
modelship config --storage ./models
modelship config --sources modelscope,huggingface
modelship config --pull-concurrency 8
modelship config --reset storage|sources|pull-concurrency|all
```

默认存储根为 `~/.modelship/models`，默认来源顺序为 `modelscope,huggingface`，
默认 pull task 并发数为 5。成功 login 会将 peer 追加至来源列表末尾，重复登录去重；
logout（包括离线注销）移除来源并保留历史记录。可用 `modelship config --sources gpu-19,modelscope,huggingface`
调整顺序，或省略 peer 将其排除；再次明确 login 会重新追加。reset sources/all 只恢复两个 Hub。
YAML 与 JSON 保存稳定 node ID，人类文本显示当前 alias，改别名不改变绑定。
`config` 通过本地 daemon 的 IPC v8 原子执行，会按需启动 daemon。来源为空时裸 pull 返回
INVALID_SOURCE，可显式指定 --remote 或 reset sources。相对 `--storage` 在 CLI 当前目录下
转换为绝对路径。配置更新在同一文件锁下验证并原子
替换；任一字段无效时不写入部分结果。`pull_concurrency` 只限制同时运行的
pull task，不限制单任务带宽或 SDK 内部文件并发。import task 不设数量上限。

### JSON 配置输出

`config --json` 使用 schema v3，`data` 包含 `storage`、`sources` 和 `pull_concurrency`。
`sources` 是有序、唯一的 Hub 名或完整 node ID 列表，可以为空。自动化脚本应按稳定
node ID 处理 peer，使用 `remote show/list` 查询别名和端点；人类文本显示当前 alias。
配置 YAML 的三个平铺字段不变，Hub 配置无需转换；peer 通过 `config --sources` 归一化，
YAML 不保存 alias。空来源列表时裸 pull 返回 `INVALID_SOURCE`，显式来源仍可使用；
`config --reset sources` 恢复两个默认 Hub。

客户端与 daemon 使用 IPC v8，必须同步更新并重启。旧协议返回
`PROTOCOL_VERSION_MISMATCH`，不降级或同时接受两种协议；Registry 和远程 HTTP API
版本不受本次配置格式变化影响。

## HTTPS 服务

```bash
modelship server start
  [--host IP]
  [--port 0..65535]
  [--foreground]
  [--key KEY | --key-file FILE]
  [--tls-cert FILE --tls-key FILE]
modelship server status
modelship server stop
modelship server key show
modelship server key rotate [--key-file FILE]
```

首次 start 省略 `--port` 时在真实 listener 上绑定 0，由操作系统选择端口；之后省略端口
复用上次成功值。服务停止时显式 `--port 0` 重新选择。指定端口或已保存端口被占用返回
`SERVER_PORT_IN_USE`，不会静默换端口。默认 host 为 `0.0.0.0`；host 必须是 IPv4/IPv6
地址。已运行时，相同设置的普通 start 幂等返回 `changed: false`；任何不同设置返回
`SERVER_ALREADY_RUNNING`，不会改变当前端口、key 或 TLS。

普通 start 返回后 listener 由 daemon 持有，并在 daemon 重启后按 `desired_running` 恢复。
`--foreground` 持有单一 Unix IPC 租约：CLI 先输出启动回执，再等待；租约连接关闭、
`server stop`、SIGINT 或 SIGTERM 会释放租约并停止 listener，且不设置自动恢复。第二个
foreground 或普通 start 不能接管现有 foreground listener。

首次 start 生成持久 Ed25519 node ID、`msk_` bootstrap key 和自签 TLS 证书。也可同时传
`--tls-cert/--tls-key`；只传其中一个会在参数阶段失败。`--key` 可能进入 shell 历史，自动化
应使用权限受控的 `--key-file`。已初始化后不同 key 必须通过 `server key rotate` 明确轮换；
轮换使 generation 加一。`server key show` 只允许 stdin/stdout/stderr 都连接 TTY 的本地
调用，禁止 `--json`，秘密不会出现在 status、普通回执或日志。

`server status` 返回 node ID、desired/runtime state、实际 host/port、foreground、TLS mode、
TLS SPKI SHA-256、key generation、可连接 endpoint 和最近错误。V0.4.1 的 listener 开放
`info`、`auth` 和 `catalog` capability。V0.4.2 增加 `export` 和 `download`，V0.4.3 继续
开放这些能力并增加 `upload`。`GET /api/v1/info?nonce=<32-byte-base64url>` 返回
60 秒有效的节点签名证明；受认证 catalog 只返回 ready 模型元数据，不返回存储根、本机路径
或 bootstrap key。未开放的后续 capability 仍返回 `REMOTE_CAPABILITY_UNAVAILABLE`。

## 登录、注销与远程节点

```bash
modelship login REMOTE
  [--alias ALIAS]
  [--key-file FILE | --key-stdin]
  [--fingerprint SPKI_SHA256 | --ca-file FILE]
modelship logout REMOTE
modelship logout --all
modelship remote list [--limit 1..256] [--cursor CURSOR]
modelship remote show REMOTE
modelship remote alias REMOTE ALIAS
modelship remote alias REMOTE --clear
modelship remote set-url REMOTE HTTPS_URL
  [--fingerprint SPKI_SHA256 | --ca-file FILE]
```

REMOTE 可为已有小写 alias、完整 node ID 或已验证 endpoint。endpoint 接受 IPv4、方括号
IPv6、DNS 和 `https://` URL；省略 scheme 时按 HTTPS，省略端口时为 443。URL 不接受
userinfo、query、fragment 或路径前缀。alias 语法为 `[a-z][a-z0-9_-]{0,31}`，且不能使用
`local`、`modelscope`、`huggingface`、`modelship`。

login 先验证 TLS 叶证书 SPKI、info 节点签名、node ID、nonce、generation 和 capability，
随后才发送 bootstrap key。公共 PKI 直接验证证书链和主机名；私有 CA 使用 `--ca-file`。
自签入口首次登录必须与服务端 `server status --json` 核对 `--fingerprint`；仅本地交互式
非 JSON 终端会显示确认提示。非交互登录必须使用 `--key-file` 或 `--key-stdin`，不会从
参数、环境或日志推测 key。客户端不跟随重定向，不自动切换 endpoint。

每个客户端节点在每个服务端拥有独立 30 天会话；同一有效会话重复 login 返回
`created: false`。服务端 `key rotate` 提升 generation 后旧会话立即失效。`remote set-url`
必须先通过新入口重新验证同一 node ID，指向另一节点时返回 `REMOTE_IDENTITY_CHANGED`；
成功后将新入口设为 preferred，但旧入口仍保留。首版不自动 failover。

logout 在线时撤销远端 session 并删除本地 access/revoke token。离线时先删除 access token，
只保留 revoke-only token，输出 `pending` 并退出 1；daemon 持续重试，不能把 pending 报成
已撤销。重复 logout 幂等，`--all` 只处理本客户端拥有的会话。logout 保留 peer、alias、
endpoint 和历史 SOURCE。

## 远程目录与 SOURCE

```bash
modelship list [QUERY] --remote REMOTE [--limit 1..256] [--cursor CURSOR]
modelship show TARGET --remote REMOTE
modelship show --model-id REMOTE_MODEL_ID_OR_SHORT_ID --remote REMOTE
modelship list --from REMOTE [QUERY] [--limit 1..256] [--cursor CURSOR]
```

`list --remote` 在线查询对端只读 catalog；文本模式未指定 limit 时自动遍历全部页，JSON
默认返回 100 条。`show --remote` 使用远端名称、完整/短 model ID 解析，多个候选返回
`TARGET_AMBIGUOUS`，不会选择“最新”。cursor 绑定 peer node ID、catalog generation、过滤条件
和结果集摘要；catalog、alias、endpoint 或展示 IP 变化后旧 cursor 返回 `INVALID_CURSOR`。

`list --from REMOTE` 不访问网络，只在本地 model_list v3 中筛选直接来源 peer，必须与
`source=modelship` 一致。ModelShip 来源的 `source` 枚举固定为 `modelship`；SOURCE 文本
优先显示本地 alias，其次最近验证 IP，离线或 logout 后仍可显示。远端 catalog 项的 SOURCE
表示当前查询的服务端，服务端原始来源仅放在 `remote_origin`。远程 pull 完成后，本地登记的
SOURCE 是直接提供文件的 peer，服务端原始 Hub/local/ModelShip 来源仅放在 `remote_origin`。

## 拉取

```bash
modelship pull [modelscope:|huggingface:]NAMESPACE/REPOSITORY[@REVISION]
  [--to STORAGE_ROOT]
  [--background]
  [--replace]
modelship pull NAMESPACE/REPOSITORY --remote REMOTE
  [--to STORAGE_ROOT]
  [--background]
  [--replace]
modelship pull REMOTE:MODEL_TARGET
```

`--remote` 表示本次连接的远端服务，pull 从该服务拉取，push 向该服务推送。
pull 的精确小写内置值 `modelscope`、`huggingface` 分别只使用对应 Hub，无需 ModelShip login：

```bash
modelship pull Qwen/Qwen3-0.6B --remote modelscope
modelship pull Qwen/Qwen3-0.6B@main --remote huggingface
modelship pull Qwen/Qwen3-0.6B --remote gpu-19
modelship pull gpu-19:Fun-ASR-Nano-2512
modelship pull Fun-ASR-Nano-2512 --remote gpu-19
```

默认拉取在创建公开任务前按混合 Hub/peer 配置顺序解析。只有模型或版本不存在才尝试下一项，
认证、网络、TLS、完整性和歧义均停止；显式来源不回退。peer 名称精确匹配 NAMESPACE/REPOSITORY，
`@REVISION` 匹配远端 catalog 的实际冻结版本，不推断 main 到 commit 的映射；多个版本需消歧。
Hub 拉取解析不可变 revision 后提交。相同来源、不可变 revision 和存储根的已验证快照直接复用，
不新建任务。

内置 Hub 值不能与 MODEL 中的 Hub 来源前缀同时使用，同值重复也返回 INVALID_ARGUMENT。
旧来源前缀写法保留；`@REVISION` 可包含 `/`。Hub 沿用现有 SDK/token 凭证处理。
其他 REMOTE 值明确从已登录 peer 拉取，可为 alias、node ID 或已验证 endpoint；
`https://modelscope` 等 endpoint 仍按 peer 处理，不根据域名猜测 Hub，也不回退。
peer 简写使用 `REMOTE:MODEL_TARGET`，其中 REMOTE 是已登录 alias 或完整
node ID；旧的 `REMOTE/NAMESPACE/REPOSITORY` peer、DNS、`host:port` 写法不再兼容。普通两段
`NAMESPACE/REPOSITORY` 进入配置的默认来源顺序，不被首段 alias 劫持。完整 HTTPS 模型 URL
仍可直接使用；带端口的 endpoint 使用 `--remote`，避免与模型分隔符混淆。`--remote` 不可与
远程简写同时使用。显式 peer `--remote` 下的 `modelscope:` 或 `huggingface:` 字样属于远端模型名称，
不切换到 Hub 来源。冒号简写和显式 peer 共用远端目标解析，均支持单段名称（如
`Fun-ASR-Nano-2512`）、Unicode/可见标点名称、两段模型名、完整 model ID，或
`NAME@<64位内容摘要>` 消除同名歧义。名称须非空且不含空白、控制或不可见字符。
冒号仍分隔来源；DNS 前缀和 `HOST:PORT/NAMESPACE/REPOSITORY` 使用显式 `--remote`。
名称包含额外冒号或恰好符合远程简写形状时，先用
`list --remote REMOTE` 取得完整 model ID，再以 `pull MODEL_ID --remote REMOTE` 拉取。
模型名部分最多包含一个 `/`，更多层级也使用完整 model ID；`@` 后的版本可包含 `/`。

远程 pull 先持久化本地 task，再创建服务端 export lease。export 异步准备 SHA-256 清单；
manifest 每页最多 256 项且编码后最多 256 KiB。文件使用独立 streaming transport，强 ETag
就是 manifest SHA-256；普通 retry 用 ETag 与 Range 续传，`--fresh` 更换 staging key 从头
下载。逐文件摘要与整模型摘要全部验证后，才原子发布到
`<storage-root>/local/<64位内容摘要>/`。相同存储根中的相同内容与既有 managed import 或
其他 peer/name 共享物理对象，但逻辑来源和 provenance 独立保留。

默认前台观察到终态。`--background` 在任务已持久化后返回，不表示下载已完成。
`Ctrl+C` 只停止观察，不取消 daemon 拥有的任务。`--replace` 只在新快照验证并原子
提交成功后替换旧快照。远程 pull 同样使用 `task --watch/--cancel/--retry [--fresh]`；
logout、key rotation、server stop、export expiry 或取消会终止相关流，未验证 staging 不会
成为 ready。

## 推送

```bash
modelship push MODEL_TARGET --remote REMOTE [--background]
modelship push --model-id MODEL_ID_OR_SHORT_ID --remote REMOTE [--background]
modelship push MODEL_TARGET REMOTE [--background]
modelship push --model-id MODEL_ID_OR_SHORT_ID REMOTE [--background]
```

`--remote REMOTE` 与原有位置 REMOTE 写法等价；只能使用其中一种，即使值相同也不能同时
指定。MODEL_TARGET 与 `--model-id` 也只能选择一种。没有默认接收端。
当前 push 不支持 Hub 上传；四种入口均在提交前拒绝 `modelscope`、`huggingface`，返回
INVALID_ARGUMENT，不创建任务或连接 peer。peer 未启用 upload 仍返回
REMOTE_CAPABILITY_UNAVAILABLE。

push 只选择本机 ready 模型，REMOTE 是唯一接收端，可使用已登录 alias、node ID 或已验证
endpoint。发送端不需要启动 listener，接收端必须运行 HTTPS 服务并开放 `upload`。命令不接受
目标存储路径：B 始终使用自己的存储配置，A 返回的 remote model/task ID 也不作为本地 ID。

A 先持久化 push task，再准备稳定导出快照并上传分页 manifest。文件严格按清单和文件 offset
顺序发送，单个 chunk 最大 8 MiB；B 只在字节已经写入、同步并提交 Registry 后返回 durable
offset。相同 offset 与 chunk SHA-256 的重放幂等，错误 offset、长度、摘要、路径或清单明确
失败。B 在完整接收后逐文件和整模型校验，通过 journal 与原子 rename 发布到
`<storage-root>/local/<64位内容摘要>/`，最后完成 receive task。

前台 push 输出 `task_submitted`、有界进度、恰好一个 `transfer_receipt` 和终态。回执包含
operation ID、本地 push task ID、目的 peer、远端 receive task/model ID、内容摘要和提交时间；
B 的登记持久完成前 A 不报告 completed。push 不改变源模型的 SOURCE、`latest_task_id` 或
原获取任务唯一性。


push 显示接收端已确认的字节、有效速率、上传 ETA 和文件确认数。准备导出与等待接收端提交
分别显示动态阶段提示；上传 100% 后仍需等待提交回执。断点已有字节计入进度，但不计入本轮
速率。上传明细最多 5 行，分页外当前文件只显示路径；10 秒无新增确认时隐藏旧速率和 ETA。

push 使用 `task --watch/--cancel/--retry [--fresh]`。普通 retry 先按原 operation 查询持久
commit receipt，再复用 B 已确认的 durable offset；`--fresh` 仅在 commit 决定前重置接收
staging。commit 响应丢失、取消或 logout 无法确认结果时返回
`REMOTE_COMMIT_UNKNOWN`，不能假定失败并重复发布。重新登录后的同一 client node 可 reclaim，
其他 node 不可接管。撤销先完成时 B 不得开始发布；commit 决定先完成时按 journal 恢复真实
回执。

## 导入

```bash
modelship import PATH
  [--recursive]
  [--name NAME]
  [--label LABEL]
  [--copy]
  [--to STORAGE_ROOT]
  [--background]
  [--replace]
```

默认原地登记一个模型目录，名称取目录末级。名称允许除空白、控制字符和默认不可见字符
之外的可见 UTF-8，包括 `/`、`@`、`:`、反斜杠、点、ID 前缀、中文和可见 emoji；长度为
1..128 个 Unicode 字符。`--to` 隐含 `--copy`；复制模式将已验证快照发布到
`<storage-root>/local/<64位内容摘要>/`，名称不参与路径计算，相同存储根中的同内容登记共享
物理对象。`--recursive` 按 `.modelship-model` 或常见配置/权重文件发现模型根，与 `--name`
和 `--label` 互斥；任一候选无效时整批不创建任务。

每次 import 都重新读取所有普通文件并计算 SHA-256。resolved revision 是完整内容摘要的
前 40 位，完整摘要为 64 位。相同原地内容复用模型 ID；原地内容改变默认失败，
只有 `--replace` 创建新登记并保留 superseded 历史。符号链接、特殊文件、非 UTF-8
路径和扫描期间变化的内容会被拒绝。

## 目标与查询

模型 ID 为 `mdl_<26位ULID>`，任务 ID 为 `tsk_<26位ULID>`。文本输出使用当前 Registry
中最短唯一 ID，ULID 部分最少 12 位，发生前缀碰撞时自动延长。JSON/JSONL 始终
输出完整 ID。自动化应保存完整 ID。

```bash
modelship list [QUERY] [--state ready|pending|missing|all]
  [--name NAME]
  [--source modelscope|huggingface|local|modelship]
  [--remote REMOTE | --from REMOTE]
  [--limit 1..256]
  [--cursor CURSOR]
modelship show TARGET [--source modelscope|huggingface|local|modelship]
modelship show --name NAME [--source modelscope|huggingface|local|modelship]
modelship show --model-id MODEL_ID_OR_SHORT_ID [--remote REMOTE]
modelship show --task-id TASK_ID_OR_SHORT_ID
```

`list` 的 `STATE` 只表示可用性：有可用快照为 ready；没有可用快照且获取任务活动为
pending；没有可用快照且获取失败或取消为 missing。精确任务阶段由 `task` 命令显示。
ready 模型的 replace/retry 失败或取消时仍保持 ready，因为旧快照仍可用。

本地 `list` 不带 `--limit` 的文本模式读取全部页；JSON 默认每页 100 条。cursor 绑定当前
query、state、source 和列表契约版本，不能换过滤条件复用。位置 QUERY 与 `--name`
互斥；发现列表不使用 4096 项动作候选上限。`--remote` 与 `--from` 互斥；`--remote` 只允许
ready/all 且不能再指定 source，`--from` 只与 `source=modelship` 兼容。`show` 统一显示模型或
任务；远端 show 不接受 task ID。

位置 QUERY/TARGET 不按字符形态预选类型。daemon 同时执行 Unicode 16 NFKC full-casefold
名称包含、远端限定引用、model ID 和 task ID 解释器，并对全部命中去重。精确同名、完整或
短 ID 与远端引用之间没有优先级，也没有 exact-first fallback。`--name` 把 `/`、`@`、`:`
等保留字符按精确名称处理；`--source` 在名称、ID 和远端引用分支生成候选前统一过滤来源；
`--model-id` 和 `--task-id` 只解释对应资源类型，均接受完整 ID 或合法短 selector。短
selector 的 ULID 后缀为 12..25 位；后缀接受 ASCII 大小写并规范化为大写，`mdl_`/`tsk_`
类型前缀必须为小写。

`show`、`remove`、`task --watch`、`task --cancel`、`task --retry` 和 `task --delete` 遇到多个合格候选时，
仅在非 JSON 且 stdin、stderr 都是 TTY 的情况下显示编号菜单；选中后只使用完整 model
ID 或 task ID 执行动作。非 TTY 或 JSON 模式不读取 stdin，稳定返回
`TARGET_AMBIGUOUS`，其中包含完整候选和可直接执行的精确命令。短 ID 的全部 ID 命中和
同形名称命中进入同一普通候选流程，不存在短 ID 专用错误分支。

人类多候选使用每项一行的横向表格。模型表显示最短唯一 model ID、name、source、
完整 resolved revision、state、size 和客户端本地创建日期，不显示 storage root 或 path。
同一模型候选集不允许出现 `SOURCE + REVISION` 完全相同的项。完整路径继续由选中后的
`show` 详情或 `remove` 确认预览提供。混合 model/task 候选分为两个表格区段，并使用一套
跨区段全局编号。

## 移除登记

```bash
modelship remove MODEL_TARGET [--source modelscope|huggingface|local]
  [--all-revisions] [--yes]
modelship remove --name NAME [--source modelscope|huggingface|local]
  [--all-revisions] [--yes]
modelship remove --model-id MODEL_ID_OR_SHORT_ID [--yes]
```

remove 只注销 Registry 登记，永不删除模型文件或任务历史。成功输出明确列出保留
路径，JSON 固定包含 `files_deleted: false`。CLI 先解析或选择精确登记，再展示删除计划，
最后才确认；只有输入完整小写 `yes` 才提交。非 TTY 和 JSON 必须传 `--yes`。
`--yes` 只跳过最终确认，不能代替多候选选择。

`--all-revisions` 是唯一批量入口。daemon 先按 remote
`(source, namespace, repository)` 或 local `(local, normalized_name)` 形成来源组；一个
位置 TARGET 命中多个来源组时，TTY 显式选择，非 TTY/JSON 返回 `TARGET_AMBIGUOUS` 和
经过 POSIX shell quoting 的 `--name ... --source ...` 替代命令。它不会隐式跨来源组。
提交时 daemon 会原子重校验完整计划，任一相关活动任务或候选集合变化都会使整批以
`STATE_CONFLICT` 零修改回滚。

## 任务

```bash
modelship task
  [QUERY | --name NAME | --model-id MODEL_ID_OR_SHORT_ID | --task-id TASK_ID_OR_SHORT_ID]
  [--source modelscope|huggingface|local|modelship]
  [--state active|failed|completed|canceled|all]
  [--kind pull|import|push|receive]
  [--limit 1..256]
  [--cursor CURSOR]
  [--watch | --cancel | --retry | --delete]
  [--fresh]
  [--background]
  [--yes]
  [--dry-run]
```

`task` 默认显示全部 active 任务和最新 20 个 failed 任务。不带动作 option 时为发现列表；
`--state/--kind/--limit/--cursor` 只用于列表。任一动作 option 要求恰好一个目标，动作选项
互斥；`--fresh/--background` 只能与 `--retry` 使用；`--yes/--dry-run` 只能与 `--delete`
使用。watch 连接持久化快照并观察到
终态；`Ctrl+C` 退出 130 但不取消任务。cancel 是显式状态修改。retry 创建新任务并
保留父任务历史；默认复用已校验 staging，`--fresh` 只清理被选任务的 staging。
cancel 和 retry 在编号选择后不再询问 `yes`。模型目标的 retry 只选择每个登记当前的
retryable 叶子；同一 parent 的并发 retry 只允许创建一个 child，不会产生 sibling。
位置 QUERY 使用与 `show` 相同的跨来源多解释器并集；`--model-id` 只建立匹配完整或短
model selector 的模型登记任务范围，`--task-id` 只建立匹配完整或短 task selector 的任务
范围。列表允许短 selector 返回多行；watch/cancel/retry/delete 要求唯一动作候选。
`--name/--source` 按精确名称和来源缩小任务范围。
`--source` 只能与位置 QUERY 或 `--name` 使用。发现分页可完整遍历超过 4096 项。

### 删除失败/取消任务

```bash
modelship task --task-id TASK_ID_OR_SHORT_ID --delete --yes --json
modelship task FULL_TASK_ID --delete --yes
modelship task UNIQUE_SHORT_TASK_ID --delete --dry-run
```

`--delete` 只允许 `failed` 或 `canceled` task，且任务必须没有 child、active descendant、
运行中的 worker、未恢复 journal、staging lock 或其他删除 intent。有 retry child 时先删除
child，再删除 parent；不提供批量或强制删除。共享 staging 若仍被 active 或可重试 task 使用，
返回 `TASK_NOT_DELETABLE`；只有非活动不可重试引用时可删除当前 task 记录，但物理 staging
保留给剩余引用，直到共享组最后一个引用删除。active、completed 或其他安全检查失败也返回
`TASK_NOT_DELETABLE`。

TTY、非 TTY、JSON 和 CI 都接受唯一短 task ID。短 ID 先解析为完整 `tsk_` ID，计划、确认
错误、提交、幂等回执和 JSON 输出随后只使用完整 ID。TTY 删除会展示计划并要求输入完整
小写 `yes`；非 TTY/JSON 必须传 `--yes`，否则在唯一性解析后返回带完整 task ID 的
`CONFIRMATION_REQUIRED`。`--dry-run` 只预览，不写 Registry、不创建 intent、不删除文件。

确认并提交后，成功输出只有一行：新删除为
`✓ Success: Task <FULL_TASK_ID> deleted`，幂等重放为
`✓ Success: Task <FULL_TASK_ID> already deleted`。计划中的原状态、staging 路径、物理动作、
预计字节和模型登记处理不在成功行中重复，完整结构化结果仍由 `--json` 返回。命令会删除
task 记录及其关联历史，并删除该任务独占的
`<storage-root>/.modelship-staging-v1/<staging_key>/`；远端 pull 使用 `stg_<ULID>`，managed
copy-import 使用 task ID 作为 staging key，其工作内容位于根内的 `/import` 子目录；external
in-place import 没有 staging。文件已不存在也视为成功。ready 模型
最终目录、external import 源目录、共享 staging、`local/<full-content-digest>/` managed
object 和未知/旧 staging 永不由此命令删除。daemon 崩溃或权限失败会保留删除 intent，
后续启动恢复或重试继续处理。

P16 删除了 `task --model/--model-name` 和 `task watch/cancel/retry TARGET` 形状。对应迁移为
`task QUERY`、`task --name NAME` 以及 `task TARGET --watch|--cancel|--retry`；旧形状返回
`INVALID_ARGUMENT`，不会自动改写或重新执行。

## 输出和退出码

TTY 下载显示一条真实字节总进度、全量状态计数和最多 5 个活动/异常文件，动态区最多 8 行。
复制导入显示总进度、处理文件数和当前文件。长路径按终端宽度省略，窗口较矮时减少明细；
文件名列按本帧可见路径紧凑对齐，路径与指标至少两空格分隔；数值刷新不改变列宽，
可见文件集合或尺寸变化时允许重新对齐。窗口缩放后允许保留一份历史快照，极小/未知尺寸使用纯文本降级。校验从实际已读字节开始，
提交期显示 `verifying (finalizing)`。非 TTY 正常进度按至少 5 个百分点或满 10 秒的变化限频，
异常立即输出且每次最多列出 3 个路径。完整文件清单可用 `show --task-id <ID>` 或 `--json` 查看。

人类成功动作以 `✓ Success: ` 开头，普通错误和失败任务终态以 `✗ Failed: ` 开头；错误
首行不显示 `[ERROR_CODE]`，必要的 `Action:`/`Try:` 仍在后续行提供。TTY 只将成功/失败前缀
分别着绿色/红色，消息正文不着色；stdout 与 stderr 独立检测。设置 `NO_COLOR` 或重定向
对应 stream 会禁用 ANSI，但保留 `✓`/`✗`。自动化必须使用 JSON/JSONL 和退出码，不解析
这些人类前缀。

remove 每个登记只输出一行，并用 `unregistered` 明确表示仅注销登记；路径存在时显示
`files kept at <PATH>`，路径已不存在时显示 `retained path already absent: <PATH>`。task cancel
只输出 `canceled`、`already canceled` 或 `already completed` 单行，不重复 State/Retry。
任务提交首行使用 `Task <ID> created`，retry 在同行附带 parent；后台任务继续保留
`Watch:`/`Cancel:`。任务完成、失败和取消的终态也使用同一成功/失败前缀。
成功 push 在终态前额外输出一次 `transfer_receipt`；结构化回执是跨节点提交事实，不能用
传输进度 100% 或本地 task ID 推测远端 model/task ID。

| 退出码 | 含义 |
| --- | --- |
| 0 | 命令成功；background 只表示任务已持久化 |
| 1 | 路径、来源、任务、存储、完整性、状态失败，或离线 logout 尚待远端撤销 |
| 2 | 参数、配置、歧义目标或确认要求错误 |
| 3 | daemon、Registry 或 IPC 基础设施失败 |
| 130 | 用户中断前台 watch，任务继续 |

## JSON/JSONL 脚本迁移

V0.4.7 延续 output v2 与 `model_list` v3。脚本必须先按 `type` 选择契约，再检查该类型的
`schema_version`；不能假设所有文档都使用版本 2。列出模型的 jq 示例：

```bash
modelship list --json |
  jq -er '
    select(.type == "model_list" and .schema_version == "3")
    | .data.items[]
    | [.model_id, .name, .source, .source_display, .state] | @tsv
  '
```

注销退出 1 可能是 pending logout，本地 access token 已经删除。保留退出码并检查每项状态：

```bash
set +e
modelship logout --all --json >logout.json
logout_status=$?
set -e
test "$logout_status" -eq 0 -o "$logout_status" -eq 1
jq -e '
  select(.type == "logout_result" and .schema_version == "2")
  | all(.data.items[]; .local_credentials_removed == true)
' logout.json
```

pull、import、push、watch 和前台 retry 是 JSONL。以下 Python 消费者逐行解析、保留完整 task
ID，并把 `REMOTE_COMMIT_UNKNOWN` 交给原 task 的 retry/receipt 对账，绝不新建补偿 push：

```python
import json
import sys

terminal = {"task_completed", "task_failed", "task_canceled"}
for raw_line in sys.stdin:
    event = json.loads(raw_line)
    if event.get("schema_version") != "2":
        raise RuntimeError("unsupported ModelShip output schema")
    if event.get("type") == "error":
        code = event["error"]["code"]
        if code == "REMOTE_COMMIT_UNKNOWN":
            raise RuntimeError("retry the original task to reconcile its receipt")
        raise RuntimeError(code)
    if event.get("type") in terminal:
        task = event["data"]["task"]
        print(task["task_id"], task["status"], task["remote_commit_status"])
```

分页消费者必须继续读取 `next_cursor`/`files_next_cursor`，传输进度 100% 也必须等待终态或
持久 `transfer_receipt`。本节示例随安装包交付；完整字段对照由仓库的 CLI output v2
migration contract 定义。

## 远程运维观察

`server status --json` 的 `staging_bytes_used`、`staging_bytes_limit` 和
`reclaimable_operations` 用于观察当前 home；任务级占用和恢复入口使用
`task --state active|failed --json`、`show --task-id ... --json`、`task --retry [--fresh]` 与
`task --delete`。没有批量删除远程 staging 或 commit receipt 的命令，不能直接编辑 Registry
或手工删除 staging。固定配额和安全清理顺序见恢复文档。

域名可直接作为 REMOTE，例如 `modelship login models.example.com:8443 ...`。四层代理只允许
TCP/TLS 透传；客户端验证的 TLS SPKI 和 node ID 必须仍属于后端 listener。TLS 终止代理、
HTTP redirect 和自动 endpoint failover 不在 CLI v1 范围。

V0.4.7 提供认证、远程 list/show、pull/export/download 和 push/upload/receive。CLI v1
仍不提供 `node`、远程删除、任意 URL 代下载、remote shell、模型最终文件清理、部署或推理
命令，也不支持 TLS 终止代理或自动 endpoint failover。`task --delete` 只清理失败/取消任务
和其可证明归属的 staging。
