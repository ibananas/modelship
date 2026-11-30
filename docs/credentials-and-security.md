# 凭证与安全

## Hugging Face

ModelShip 通过锁定版本的 Hugging Face 官方 SDK 读取凭证。在首个会启动 daemon 的
命令前设置 Token：

```bash
export HF_TOKEN=<token>
modelship pull huggingface:<namespace/repository>
```

也可使用 Hugging Face 官方工具保存的凭证。`modelship login` 只认证另一台 ModelShip，
不登录 Hugging Face；ModelShip 不接管、复制或把 Hub SDK 凭证写入 Registry。

## ModelScope

ModelShip 使用 ModelScope 官方 SDK 的默认凭证发现。可在 daemon 启动前设置：

```bash
export MODELSCOPE_API_TOKEN=<token>
modelship pull modelscope:<namespace/repository>
```

SDK 支持的环境变量和凭证文件可能随上游版本变化，应以发布包锁定版本的官方
文档为准。

## 进程继承边界

CLI 按需启动 daemon，daemon 再启动每个任务的 worker。环境变量 Token 使用 daemon
启动时继承的值；修改当前 shell 环境不会改变已在运行的 daemon。官方 SDK 凭证
文件则由新 worker 按 SDK 规则读取。

## Server 身份、bootstrap key 与 TLS

首次 `modelship server start` 使用系统 CSPRNG 生成 Ed25519 节点身份和 32 字节 bootstrap
key，并默认生成自签 TLS 证书。节点私钥、key 和实际采用的 TLS 材料持久化在
`~/.modelship/remote/`；重启复用同一 node ID、端口、TLS SPKI 和 key generation。用户通过
`--tls-cert` 与 `--tls-key` 提供的文件必须成对出现，验证通过后复制到私有托管目录，不依赖
原文件后续存在。

bootstrap key 格式为 `msk_` 加无填充 base64url。直接使用 `--key` 可能把秘密写入 shell
历史或进程参数，自动化应优先使用 `--key-file`。普通 start、status、JSON 和日志不输出原始
key；`server key show` 只接受本地 Unix IPC 且 stdin/stdout/stderr 都连接 TTY，并禁止
`--json`。`server key rotate` 通过原子文件替换和恢复 journal 更新 key，再使 generation
精确增加一。V0.4.7 的 session 创建和每次授权都在同一 auth epoch 下比较 generation；
generation 持久提交后，旧 generation 会话不能再次授权成功。

HTTPS listener 在 V0.4.7 返回 `/api/v1/info` 的 node ID、公钥、TLS SPKI、key generation、
过期时间、nonce 和 Ed25519 proof，并开放 auth、受限只读 catalog、export、download 和
upload。
catalog 只返回可导出的 ready 模型元数据，不返回存储根、本机路径或 bootstrap key；文件
只能由已认证 session 为自己创建临时 export lease 后按 manifest 索引读取。upload 只能由
已认证 session 为所属 client node 创建 transfer，并在接收端本地 storage root 形成 receive
task；发送方不能指定任意服务端路径。

## ModelShip 登录与会话

`modelship login REMOTE` 先完成 TLS 与节点签名验证，再发送 bootstrap key。正常公共 PKI
验证证书链和主机名；私有 CA 使用 `--ca-file FILE`。自签入口首次连接必须核对服务端
`server status --json` 给出的 SPKI 并使用 `--fingerprint`；交互式终端可确认显示的指纹，
JSON、CI 或重定向等非交互模式不会提示。客户端不跟随 HTTP 重定向，不支持 TLS 终止代理，
每次新连接都会重新验证证书 SPKI、node ID、nonce 和 capability 后才发送凭证。

交互登录可安全提示输入 bootstrap key；非交互登录必须使用 `--key-file` 或 `--key-stdin`。
成功后访问 token 与独立 revoke token 写入 `~/.modelship/remote/credentials/` 的 `0600`
文件，Registry 只保存引用。每个客户端节点、服务端节点和 key generation 的会话相互隔离，
有效期为 30 天。服务端只保存 token 摘要。

`modelship logout REMOTE` 或 `logout --all` 先删除本地访问能力。在线时用 revoke token 完成
远端撤销；离线时返回 `LOGOUT_REVOCATION_PENDING` 语义的 pending 结果，仅保留 revoke-only
token，并按有界退避持续重试到成功或 token 到期。重复 logout 幂等返回 already logged out，
不会把尚未完成的远端撤销报告为成功。alias、endpoint 与历史 SOURCE 不随 logout 删除。

## Key 与 TLS 轮换验证

bootstrap key 和 TLS 证书是两套独立边界。`server key rotate` 保留 node ID、监听端口与
TLS SPKI，使 key generation 精确加一并立即使旧 generation 的会话失效。轮换前确认没有
需要旧会话继续提交的传输，保存非秘密状态，然后执行：

```bash
modelship server status --json >server-before.json
modelship server key rotate --json
modelship server status --json >server-after-key.json
jq -e --slurpfile before server-before.json '
  .type == "server_status"
  and .data.node_id == $before[0].data.node_id
  and .data.tls_spki_sha256 == $before[0].data.tls_spki_sha256
  and .data.key_generation == ($before[0].data.key_generation + 1)
' server-after-key.json
```

`server key rotate` 不在 JSON 或日志中返回新 bootstrap key。管理员只可在服务端本地完整
TTY 用 `modelship server key show` 读取并转存到权限为 `0600` 的 key file；客户端随后用
该文件重新 `login`。旧会话上的 catalog/transfer 请求应返回认证失败，不能通过恢复旧 key
文件降回旧 generation。

TLS 轮换使用管理员准备的匹配证书/私钥对；ModelShip 不代替 CA 签发证书。记录 node ID、
port、key generation 和旧 TLS SPKI 后停止 listener，再以相同 host/port 启动：

```bash
modelship server status --json >server-before-tls.json
server_host=$(jq -r '.data.host' server-before-tls.json)
server_port=$(jq -r '.data.port' server-before-tls.json)
modelship server stop --json
modelship server start --host "$server_host" --port "$server_port" \
  --tls-cert /etc/modelship/tls.crt \
  --tls-key /etc/modelship/tls.key --json >server-after-tls.json
jq -e --slurpfile before server-before-tls.json '
  .type == "server_action"
  and .data.server.node_id == $before[0].data.node_id
  and .data.server.key_generation == $before[0].data.key_generation
  and .data.server.tls_spki_sha256 != $before[0].data.tls_spki_sha256
' server-after-tls.json
```

客户端必须从受信渠道取得新 SPKI 或 CA，再验证同一 node ID。自签/固定 SPKI 客户端执行
`modelship remote set-url gpu-b https://models.example.com:8443 --fingerprint <NEW_SPKI>`；
私有 CA 使用 `--ca-file`。不要用 `--fingerprint` 接受未核对的值，也不要通过删除 peer 后
重新建一个未知身份来绕过 `REMOTE_IDENTITY_CHANGED`。

## Pending logout 核验

离线注销退出 1 仍表示本地 access token 已删除，不能仅按退出码判断凭证仍有效。自动化应
保存 JSON 并检查每项 `local_credentials_removed` 与 `server_revocation`：

```bash
set +e
modelship logout gpu-b --json >logout.json
logout_status=$?
set -e
test "$logout_status" -eq 0 -o "$logout_status" -eq 1
jq -e '
  .type == "logout_result"
  and all(.data.items[];
    .local_credentials_removed == true
    and (.server_revocation == "revoked"
         or .server_revocation == "pending"
         or .server_revocation == "not_needed"))
' logout.json
modelship remote show gpu-b --json
```

pending logout 时保留 revoke-only token，让 daemon 在原 endpoint 恢复后重试；不要手工删除
credential 文件。再次执行 `modelship logout gpu-b --json` 是幂等的，可用于确认结果已变为
revoked/already logged out。peer、endpoint、alias 与历史 SOURCE 保留并不表示会话仍有效。

## 域名与 TCP/TLS 透传

公共 PKI 或私有 CA 证书覆盖域名时，可直接执行
`modelship login models.example.com:8443 ...`。需要四层代理时，代理只能转发原始 TCP 字节，
例如在代理主机使用 `socat TCP-LISTEN:9443,reuseaddr,fork TCP:10.0.0.8:8443`，客户端再登录
`proxy.example.com:9443`。首次登录使用的 `--fingerprint` 必须仍是后端 ModelShip listener
的 TLS SPKI；`remote show --json` 中 node ID 与 SPKI 应与服务端 `server status --json`
一致。P28 的离线 smoke 真实转发 TLS 字节验证了这一边界。

TLS 终止、解密后重新签发、HTTP redirect、反向回调或 L7 路径前缀均不受支持。若必须在
代理终止 TLS，应把代理后的连接视为未支持架构，不能关闭证书、节点证明或 authority 校验。

## 远程传输数据面

远程 pull 的控制 JSON 仍受 1 MiB 上限约束；manifest 每页最多 256 项且编码后最多
256 KiB。模型文件使用独立 streaming transport，不完整收集 response body，也不占用普通
或保留 revoke 控制槽。download、export stream、export preparation 和 SHA-256 工作池分别
有固定并发上限；单个 peer 也有独立 export 限额。

每个文件使用 manifest 中的完整 SHA-256 作为强 ETag。续传只接受与当前 ETag 一致的单一
Range；响应的长度和 `Content-Range` 必须与请求及 manifest 一致，否则任务以协议或完整性
错误失败。文件流只对连续 60 秒无进展超时，不设置单文件、整模型或 HTTP 连接总时限。
每次重连都会重新验证 TLS 证书/SPKI、节点证明、peer node ID 和 session generation，不把
token 发送到重定向或另一 authority。

服务端 external import 必须先固化为私有 staging 副本并计算 SHA-256，不能把源目录后续变化
暴露给下载者。客户端拒绝绝对路径、`..`、重复路径、非 UTF-8、符号链接和特殊文件；逐文件
摘要与整模型摘要全部匹配后，才通过 journal 和原子 rename 发布 managed object。logout、
key rotation、server stop、export release/expiry 或 task cancel 会使相关准备与文件流失效，
未完成 staging 不会被登记为 ready。

push 使用与控制请求分离的 upload transport。创建 transfer、提交 manifest、查询 offset、
commit、cancel 和 reclaim 都重新执行 session、client node、generation 与 operation ownership
检查；每个 chunk 在读取 body 前完成鉴权、空间预算和 receive 许可判断。单个 chunk 最大
8 MiB，应用复制缓冲最大 256 KiB，不把文件 body 完整收集到内存，也不占普通或保留 revoke
控制槽。

接收端只返回已经写入、`fdatasync` 并提交 Registry 的 durable offset；offset 与 chunk
SHA-256 必须同时匹配才允许幂等重放。绝对路径、`..`、重复路径、符号链接、特殊文件、错误
顺序、长度或摘要全部 fail closed。完整内容逐文件和整模型校验后，才通过 journal、原子
rename 和 Registry 事务发布。commit 决定与会话撤销在同一线性化边界：撤销先完成则不能
开始发布，决定先持久化则必须恢复并保存真实 commit receipt，不能因响应丢失重复发布。

同一 client node 重新登录后可 reclaim 原 transfer，其他 node 即使拥有有效 session 也不能
接管。payload 或 Registry metadata 空间不足会在接收 body 前返回
`TRANSFER_STORAGE_LIMIT`；旧 commit receipt 仍保留用于对账。完成回执不保存 token、
bootstrap key、本机任意路径或发送端秘密。

## 保护边界

- Token 只通过 daemon 继承环境或 SDK 自身凭证存储读取。
- worker 错误写入 IPC、Registry 或日志前，会移除已知 Token、Bearer header 和带 Token
  的查询参数。
- `~/.modelship` 和日志目录权限为 `0700`；`config.yaml`、`daemon-v1.sock`、
  `daemon-v1.lock`、`registry-v2.db` 和 `modelshipd-v1.log` 使用 `0600`。旧开发版本留下的
  `registry-v1.db` 不由 V0.4.7 打开或修改。
- `~/.modelship/remote` 与 `remote/tls` 使用 `0700`；节点私钥、bootstrap key、轮换 journal
  和 TLS 私钥/证书托管文件使用 `0600`。`remote/credentials` 也为 `0700`，access/revoke
  token 文件为 `0600`。日志和错误不记录 key、token 或私钥内容。
- Unix socket 校验对端 UID；CLI 不直接读取 SQLite。
- worker 只接收当前任务的请求和 staging 目标，不接收 Registry 文件路径。
- 远端 manifest 和本地 import 都拒绝绝对路径、`..` 越界、重复路径、符号链接和特殊
  文件。
- 本地显示名称永远不参与路径拼接；copy import 路径只由 canonical storage root、固定
  `local` 目录和完整内容摘要构成。来源组替代命令统一执行 POSIX shell quoting。

不要把 Token 写进模型引用、文件路径、URL 或 shell 历史。怀疑泄露时，应立即在对应
平台吊销 Token，并检查 `~/.modelship/logs/modelshipd-v1.log` 与任务错误。正式 QA 会扫描
stdout、stderr、Registry、daemon 日志和发布树中的凭证、私钥和可疑长 Token。
