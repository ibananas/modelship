# 故障恢复

## 先确认任务和模型状态

```bash
modelship task
modelship task --state active
modelship task --state failed
modelship list --state pending
modelship list --state missing
modelship show <TARGET>
```

位置 `TARGET` 会同时按 Unicode 名称包含、远端引用、model ID 和 task ID 解释并合并跨来源候选。
需要机械限定时使用 `--name [--source]`、`--model-id` 或 `--task-id`；显式 ID option 接受
对应类型的完整 ID 或 12..25 位 ULID 前缀短 selector。历史任务与自动化应保存 JSON 中的
完整 task ID。名称、远端引用或短 ID 命中多个对象时，TTY 要求显式选择，非 TTY、JSON
或 CI 返回 `TARGET_AMBIGUOUS`。

错误输出包含稳定 code、retryable 和可执行 action。daemon 日志位于
`~/.modelship/logs/modelshipd-v1.log`。

## CLI 退出或终端断开

任务由 daemon 拥有。关闭终端或按 `Ctrl+C` 只停止当前观察，可重新连接：

```bash
modelship task <TARGET> --watch
```

JSONL 在中断前已输出的每一行仍然有效；中断不会追加伪终态事件。

## 失败后重试

取消回执可能早于原执行器退出。retry 会先等待原执行器和相关清理结束，再复用或清理
staging；等待超时返回 `STATE_CONFLICT`，目录保持原样，可在执行器退出后重试。
Hub 的 fresh 同时清理所选来源的临时快照和 SDK 工作元数据，不删除已发布模型。

错误的 `retryable` 字段为 true 时：

```bash
modelship task <TARGET> --retry
```

默认复用 staging 中已验证文件。只有确认 staging 不再可信时才彻底重做：

```bash
modelship task <TARGET> --retry --fresh
```

retry 创建新任务并保留 `parent_task_id` 和原请求。`--fresh` 只清理选中任务的 staging，
不删除其他任务或已完成快照。

ModelScope 任务被取消时可能保留与 manifest 目标对应的 `.incomplete` 临时文件。
普通 retry 会续传这些文件，并且只有全部 manifest 目标完整落盘后才进入校验。
使用 `--fresh` 时会先清理旧 staging；若 SDK 在本次全新下载中又产生
`.incomplete`，同样会在进入校验前补齐对应的 manifest 目标。
若单文件续传仍失败，任务保留真实来源错误和临时文件，供下次 retry 继续使用。
不要手工删除、改名或移动 staging 中的 `.incomplete` 文件。

ModelShip 远程 pull 使用同一 retry 入口。普通 retry 只有在 peer、远端 model ID、完整内容
摘要、manifest 和 staging key 全部一致时才复用已验证文件和部分文件；恢复点通过强
SHA-256 ETag 与单一 Range 重新确认，服务端返回错误 ETag、长度、`Content-Range` 或内容时
明确失败。`--fresh` 创建新的 staging key 并从零下载，不复用旧 offset。两种方式都会重新
获取/续用 export lease，并在每个新连接上重新验证 TLS/SPKI、node ID 和 session。

ModelShip push 也使用同一 retry 入口。当前尝试在 commit 请求前失败时，普通 retry 复用
原 operation、manifest 和接收端已确认的 durable offset；发送端不会越过 B 返回的 offset
猜测落盘进度。`--fresh` 只在 commit 决定前清理接收 staging 并从零上传。接收端 daemon
重启时会截断未确认尾部，重放相同 offset 时必须同时匹配 chunk SHA-256。

若 commit 已发送但响应丢失，当前 push 以 `REMOTE_COMMIT_UNKNOWN` failed 结束，并保留
`remote_commit_status=unknown`。不要创建另一个手工 push 来“补偿”；先重新登录，再对原
task 执行 `--retry`。新尝试会按原 operation 查询持久 commit receipt：B 已完成时直接对账
远端 model/receive task，不重复发布；尚未决定时才 reclaim 并续传。同一 client node 的新
session 可以 reclaim，另一 node 不能接管。

远程任务在 manifest 准备、分页、下载、校验或提交期间均可取消。daemon 重启后，持久任务
以同一 task ID 恢复，并从已提交 manifest 页和文件进度继续；服务端 export 已过期或释放时
重新创建，不能把旧 lease 当成 ready。logout、key rotation 或 server stop 中断活动流后，
任务保持 failed/canceled 或可重试状态，最终路径只有在完整校验和原子提交成功后才出现。

## 删除失败或取消任务

失败或取消任务可以在确认不再需要重试后删除：

```bash
modelship task --task-id TASK_ID_OR_SHORT_ID --delete --yes --json
modelship task UNIQUE_SHORT_TASK_ID --delete --dry-run
```

`--delete` 只接受 `failed`/`canceled` task。存在 retry child 时必须先删除 child，再删除
parent；active/completed、有 worker、未恢复 journal、staging lock 或仍被 active/retryable
task 使用的共享 staging 时会返回 `TASK_NOT_DELETABLE`。仅有非活动不可重试引用时可删除当前
task 记录但保留 staging，直到共享组最后一个引用删除。TTY、非 TTY、JSON 和 CI 都接受
唯一短 ID；TTY 需要输入完整小写 `yes`，非 TTY/JSON 需要 `--yes`。唯一性解析完成后，
计划、确认错误、提交和输出只使用完整 task ID。

删除会移除 task Registry 记录及其关联历史，并只删除可证明属于该任务的
`.modelship-staging-v1/<staging_key>`。ready 模型最终目录、external import 源目录、共享
staging、`local/<full-content-digest>` managed object 和未知/旧 staging 不会删除。文件已经
不存在时仍视为成功；确认并提交后的成功输出只显示完整 task ID 和新删除/幂等删除结果，
完整 staging 与登记处理数据继续保留在 `--json` 结果中。

删除采用持久化 deletion intent 和两阶段流程。daemon 如果在 intent 写入、文件删除或第二笔
Registry 事务之间退出，下一次启动会先完成 journal/stale recovery，再恢复 intent；权限或
I/O 失败会保留 task 和 intent，返回 `TASK_DELETE_FAILED` 并在后台重试。不要手工删除
`registry-v2.db`、`.modelship-staging-v1` 或 `.modelship-journal-v1` 中的内容。

决定提交前的 failed/canceled receive task 删除会同时解除当前 transfer attempt 引用，清空
其清单和 durable offset，保留原 operation 与幂等身份。发送方之后按原 operation 重新创建/
reclaim 并提交 manifest，从零确认字节。已决定提交或绑定成功回执的关系会在物理删除前阻断，
不删除已发布对象或回执。

人类文本失败首行使用 `✗ Failed: Task <FULL_TASK_ID> could not be deleted: <原因>`，不显示
`[TASK_DELETE_FAILED]` 或其他错误码。阻断原因会按 daemon 返回顺序完整显示并以 `; ` 分隔；
必要的 `Action:`/`Try:` 仍保留。自动化应使用 `--json` 读取 `TASK_NOT_DELETABLE`、
`TASK_DELETE_FAILED` 和结构化 `blocking_reasons`，不要解析人类文本。

## 自动 staging GC

daemon 完成恢复后会启动 staging GC，默认每 6 小时扫描一次。`failed`/`canceled` task 的
staging 在 `finished_at` 后保留 7 天；只有 Registry 能明确证明归属、没有 active/retry child、
journal、lock、删除 intent 或共享引用，且路径位于
`<storage-root>/.modelship-staging-v1/` 时才会回收。GC 删除 staging 但保留 task 历史，删除
失败会记录日志并在下一周期重试。

未知目录、符号链接、路径不一致、权限错误、旧 `.modelship-staging` 和
`local/<digest>` managed object 不会自动删除。GC 后再 retry 时，缺失 staging 会按正常新建
路径重新下载；不需要管理员手工创建目录或移动 `.incomplete` 文件。

## 远程 staging 配额、检查与清理

`server status --json` 公开本 home 的 `staging_bytes_used`、`staging_bytes_limit` 和
`reclaimable_operations`，但不提供绕过任务状态机的批量清理命令。结合任务输出和只读磁盘
统计检查占用：

```bash
modelship server status --json |
  jq '{used: .data.staging_bytes_used,
       limit: .data.staging_bytes_limit,
       reclaimable: .data.reclaimable_operations}'
modelship task --state active --json
modelship task --state failed --json
modelship show --task-id <FULL_TASK_ID> --json
du -sh <storage-root>/.modelship-staging-v1 2>/dev/null || true
```

首版每个 home 最多 128 个未完成远程 operation、每 peer 最多 16 个；每 operation 最多
预留 1 TiB，远程 staging 合计最多 4 TiB，并在 payload 与 Registry metadata 文件系统各
保留至少 1 GiB。达到限额时先停止创建新传输，按 task ID 判断恢复或清理：

```bash
# 仍需完成：普通 retry 复用已验证内容；仅在确认旧 staging 不可信时 fresh。
modelship task --task-id <FULL_TASK_ID> --retry
modelship task --task-id <FULL_TASK_ID> --retry --fresh

# 不再需要：先取消活动任务，再删除已 failed/canceled 且可证明独占的 staging。
modelship task --task-id <FULL_TASK_ID> --cancel
modelship task --task-id <FULL_TASK_ID> --delete --dry-run --yes --json
modelship task --task-id <FULL_TASK_ID> --delete --yes --json
```

不要对 `.modelship-staging-v1` 执行手工 `rm`：共享引用、receive journal、durable offset、
commit 决定或 retry child 可能仍依赖该目录。自动 GC 只处理超过 7 天且不可重试的已知组；
retryable 远程 staging 只能用对应 task 的 `--fresh` 或在安全状态下 `--delete` 显式处理。
完成 commit receipt 持久保留且当前不提供回执压缩或清理命令，不能用删 Registry 行释放空间。

## 磁盘、路径和完整性错误

- `DISK_FULL`：释放目标文件系统空间，然后重试。
- `PATH_NOT_WRITABLE`：修复存储根权限，或为新 pull/import 选择 `--to`。
- `INTEGRITY_ERROR`：先重试；持续失败时使用明确的其他来源引用，不要手工把 staging
  移到最终目录。
- `ATOMIC_REPLACE_UNSUPPORTED`：将存储根迁移到支持 Linux 原子 rename/exchange 的本地
  文件系统。
- `COMMIT_RECOVERY_REQUIRED`：保留 Registry、staging 和 journal，重启 daemon 让提交恢复器处理。
- `TRANSFER_STORAGE_LIMIT`：按错误 details 的 `payload` 或 `metadata` 释放对应文件系统空间；
  不删除历史 commit receipt，再重试创建 transfer 或发送 chunk。
- `REMOTE_COMMIT_UNKNOWN`：不要假定远端失败；恢复凭证后对原 push task 执行 retry，以原
  operation 查询 receipt。

## 静止备份与干净目录恢复

一致备份必须同时覆盖 ModelShip home、SQLite Registry 和配置中的 storage root。只复制
`registry-v2.db` 或只复制 home 会丢失模型字节、managed object 或远程 staging；在 daemon
运行时复制数据库文件也可能漏掉已提交 WAL。以下示例使用安装包内 Python 的 `sqlite3`
backup API，并要求恢复到原来的绝对 home/storage 路径。

先在无活动任务时记录非秘密状态，停止 HTTPS listener 和 daemon，再创建新备份目录：

```bash
set -eu
MODELSHIP_PREFIX=${MODELSHIP_PREFIX:-"$HOME/.local"}
MODELSHIP_HOME=${MODELSHIP_HOME:-"$HOME/.modelship"}
export MODELSHIP_HOME
STORAGE_ROOT=/srv/modelship/models
BACKUP_ROOT=/srv/backup/modelship-$(date -u +%Y%m%dT%H%M%SZ)

test -d "$MODELSHIP_HOME"
test -d "$STORAGE_ROOT"
test ! -e "$BACKUP_ROOT"
modelship task --state active --json > /tmp/modelship-active-tasks.json
jq -e '.type == "task_list" and (.data.items | length == 0)' \
  /tmp/modelship-active-tasks.json
modelship server status --json > /tmp/modelship-server-before.json
modelship list --state all --json > /tmp/modelship-models-before.json
modelship remote list --json > /tmp/modelship-peers-before.json
"$MODELSHIP_PREFIX/bin/modelshipd" \
  --home "$MODELSHIP_HOME" __shutdown-existing

install -d -m 0700 "$BACKUP_ROOT/home" "$BACKUP_ROOT/storage"
cp -a "$MODELSHIP_HOME/." "$BACKUP_ROOT/home/"
rm -f "$BACKUP_ROOT/home/daemon-v1.sock" \
  "$BACKUP_ROOT/home/daemon-v1.lock" \
  "$BACKUP_ROOT/home/registry-v2.db" \
  "$BACKUP_ROOT/home/registry-v2.db-wal" \
  "$BACKUP_ROOT/home/registry-v2.db-shm"
```

`__shutdown-existing` 在有活动任务或无法安全停机时失败；失败时不要继续备份。用 SQLite
backup API 写回一致 Registry，再复制 storage 并生成逐文件 SHA-256：

```bash
"$MODELSHIP_PREFIX/lib/modelship/venv/bin/python3" - \
  "$MODELSHIP_HOME/registry-v2.db" \
  "$BACKUP_ROOT/home/registry-v2.db" <<'PY'
import os
import sqlite3
import sys
from pathlib import Path

source_path = Path(sys.argv[1]).resolve()
backup_path = Path(sys.argv[2]).resolve()
source = sqlite3.connect(f"{source_path.as_uri()}?mode=ro", uri=True)
backup = sqlite3.connect(backup_path)
try:
    source.backup(backup)
    if backup.execute("PRAGMA quick_check").fetchone() != ("ok",):
        raise SystemExit("Registry backup quick_check failed")
finally:
    backup.close()
    source.close()
os.chmod(backup_path, 0o600)
PY
cp -a "$STORAGE_ROOT/." "$BACKUP_ROOT/storage/"
(cd "$BACKUP_ROOT" &&
  find home storage -type f -print0 | sort -z |
  xargs -0 sha256sum > SHA256SUMS)
chmod -R go-rwx "$BACKUP_ROOT"
```

恢复演练必须使用原 home/storage 已不存在的干净目录，不能覆盖运行中的目录。先把原目录
离线移到保留位置，确认变量仍指向原来的绝对路径，再执行：

```bash
set -eu
test ! -e "$MODELSHIP_HOME"
test ! -e "$STORAGE_ROOT"
(cd "$BACKUP_ROOT" && sha256sum -c SHA256SUMS)
install -d -m 0700 "$MODELSHIP_HOME" "$STORAGE_ROOT"
cp -a "$BACKUP_ROOT/home/." "$MODELSHIP_HOME/"
cp -a "$BACKUP_ROOT/storage/." "$STORAGE_ROOT/"
modelship server status --json > /tmp/modelship-server-after.json
modelship list --state all --json > /tmp/modelship-models-after.json
modelship remote list --json > /tmp/modelship-peers-after.json
```

比较前后 JSON 时，必须确认 node ID、host/port、key generation、TLS SPKI、
`desired_running`、模型 ID/摘要/最终路径、peer/endpoint/alias 和 SOURCE 一致；对每个已完成
push 的原 task 执行 `modelship show --task-id <FULL_TASK_ID> --json`，确认
`remote_commit_status=completed`。同时抽查模型文件 SHA-256、home/remote/credential 的
`0700/0600` 权限以及 listener 实际恢复。时间戳等运行态字段可变化，不能用它们代替上述
持久事实。恢复验证完成前保留原目录和备份；失败时停止新 daemon，不在两份 Registry 间
拼接表或手工复制 credential。

## daemon 或主机异常退出

下一个需要 daemon 的命令会自动重启它。未完成任务以同一 task ID 回到 queued，状态
版本递增并记录 `task_recovered`，随后从持久化 manifest、staging 和 journal 恢复。终态
任务不会重新调度。

原子提交恢复完成前，Registry 不会报告虚假 completed；重下失败也不会破坏旧 ready
快照。不要手工编辑 `registry-v2.db`、`.modelship-staging-v1` 或 `.modelship-journal-v1`。备份前应等待
活动任务结束，并同时备份 Registry 与对应模型目录。

当前版本不提供旧开发版本的数据迁移。当前程序创建的 Registry、任务、journal、删除 intent、
凭证、回执和模型字节继续支持重启与恢复。旧格式、未知 fingerprint、空文件或损坏数据库
零修改拒绝，不猜测修复或自动清空。需要恢复当前数据时，先停止 daemon，再按静止备份
流程核验摘要、home/storage 和私有权限；不要在运行中的 home 直接覆盖数据库。

## HTTPS listener 恢复

普通 `server start` 的成功 host/port、node ID、TLS 引用、bootstrap key generation 和
`desired_running` 会持久化。daemon 异常退出后，下一个本地命令先完成 Registry/journal/task
恢复，再尝试恢复 listener。端口被占用、TLS/key 文件损坏或绑定失败只把 server 状态设为
`failed` 并记录 `last_error`；本地 IPC、Hub pull 和 import 仍可使用。

使用 `modelship server status --json` 查看真实 runtime state。端口冲突不会自动改成随机
端口：先执行 `modelship server stop`，释放或更换冲突端口，再用明确端口或 `--port 0`
启动。不要删除 `~/.modelship/remote` 中的 identity、key、rotation journal 或 TLS 文件来
强迫重建；P24 持久化基线会保守拒绝不一致状态。foreground listener 的租约关闭、SIGINT/SIGTERM 或
CLI 连接 EOF 会停止 listener 并清除 `desired_running`，不会在 daemon 重启后自行恢复。

域名入口故障时先用 `modelship remote show REMOTE --json` 核对 preferred endpoint、最后验证
IP、node ID 与 TLS SPKI。四层代理只允许 TCP/TLS 透传；代理后的 SPKI 必须仍等于真实
listener 的 `server status --json`，不能把 TLS 终止证书当作 ModelShip 节点身份。可用
`socat TCP-LISTEN:9443,reuseaddr,fork TCP:10.0.0.8:8443` 建立临时离线透传，再对
`https://proxy.example.com:9443` 执行带原 listener `--fingerprint` 的 login/list smoke。
若 node ID 或 SPKI 不一致，立即停止，不使用跳过验证、HTTP redirect 或自动 endpoint failover。

## 远程会话与 pending logout

客户端重启时会校验 peer、endpoint、access/revoke credential 引用；缺失、权限错误或内容
损坏只使对应远程操作失败，不阻断本地 list/show/pull/import。不要手工复制或改写
`~/.modelship/remote/credentials`。服务端 key rotation journal 恢复会在线性化边界两侧
分别回滚旧 key 或完成新 generation，绝不会把新 key 与旧 generation 同时发布。

离线 `logout` 已删除 access token，因此不会恢复访问能力；Registry 中的 pending 记录只可
读取 revoke token 并重试 `/auth/revoke`。服务端恢复后 daemon 自动按有界退避重试，成功或
token 到期后删除 revoke token。重复执行 `logout REMOTE`/`logout --all` 是安全的。若 endpoint
证书、SPKI 或 node ID 已变化，重试保留 pending 并要求管理员先核对身份；不得通过关闭 TLS
验证、自动切换其他 endpoint 或把 access token 重新写回解决。已生效的 logout 或 key
rotation 同时使相关 export、download 和 upload 文件流失效；重新登录后必须通过
`task --retry` 创建新的授权边界，不能让旧连接继续发布。若 push 已有 commit 决定，撤销不
伪装回滚：接收端继续从 journal 恢复真实结果，发送端 retry 只查询持久 receipt。若撤销先
持久化，旧 session 不能开始发布。

当前 IPC 使用 v8；同版本重装核对进程身份和活动任务后安全停止 daemon。未知协议返回
`PROTOCOL_VERSION_MISMATCH`，不协商或降级。

## 凭证和许可错误

`AUTH_REQUIRED`、`FORBIDDEN` 和 `LICENSE_REQUIRED` 不触发来源回退。更新官方 SDK
凭证或在源站接受许可后，对失败任务重试。
