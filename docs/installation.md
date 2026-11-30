# 安装、重装与卸载

## 支持环境

- 使用 glibc 的 64 位 Linux x86_64 或 aarch64；发布包会声明实际最低 glibc 版本。
- POSIX shell，以及 `uname`、`getconf`、`sha256sum`、`cp`、`install` 等常见基础命令。
- 足够容纳内置 Python runtime、worker 依赖和模型文件的磁盘空间。
- 只有访问 ModelScope/Hugging Face 或已配置的远程 ModelShip 时需要网络；安装过程完全离线。

发布包内置可重定位 CPython 3.10 runtime 和当前架构的锁定 wheel。宿主机可以没有
Python，安装器不会修改系统 Python 或 site-packages。

## 校验并安装

`SHA256SUMS` 和 tar 包必须来自同一发布记录：

在本仓库的 [Releases](https://github.com/ibananas/modelship/releases) 页面下载对应 CPU 架构的 tar 包和 `SHA256SUMS`。自动生成的
Source code 归档仅含源码，不能直接用于以下安装步骤。

```bash
sha256sum -c SHA256SUMS
PACKAGE=modelship-0.4.7-linux-$(uname -m)
tar -xzf "$PACKAGE.tar.gz"
cd "$PACKAGE"
./install.sh
```

安装器在任何写入前验证架构、glibc、包内 `MANIFEST.sha256` 和完整文件集。默认布局：

```text
~/.local/bin/modelship
~/.local/bin/modelshipd
~/.local/lib/modelship/venv/
~/.local/share/doc/modelship/
```

安装器通过 `--no-index` 仅使用包内 wheelhouse。它可根据 `$SHELL` 向 Bash、Zsh、Fish
或 POSIX shell 配置追加 PATH；当前终端需执行安装器输出的命令或重开终端。

自定义前缀：

```bash
./install.sh --prefix /opt/modelship
```

自动化环境或不希望修改 shell 配置时：

```bash
./install.sh --no-path-update
```

安装器不会主动执行 `sudo`。

## 验证

```bash
modelship --version
modelshipd --version
modelship config
modelship --json
```

`modelship config` 仅读取本地配置；首个需要 Registry 的命令会自动启动同一安装前缀的
daemon。控制文件位于 `~/.modelship/daemon-v1.sock`、`daemon-v1.lock`、`registry-v2.db`
和 `logs/modelshipd-v1.log`。

## Registry v2 首次使用与同版本重装

V0.4.7 面向首次使用。空 home 在一个事务中直接创建 `registry-v2.db` 的
当前最终结构，fingerprint 为 `modelship-registry-v2-p24-remote-20261029`。
当前格式可以重开，旧开发格式、未知 fingerprint、错误 application/user version、
空文件以 `REGISTRY_SCHEMA_MISMATCH` 零修改拒绝；损坏而无法读取的数据库返回
`REGISTRY_OPEN_FAILED`，同样不修改。`registry-v1.db`
原样保留，不用于当前查询；不提供旧版本数据迁移、自动重建或清空。

配置只接受当前扁平结构 `storage`、`sources` 和 `pull_concurrency`；省略可选字段仍
使用当前默认值。旧 `storage.path`/`pull.sources` 配置明确失败，读取或更新失败不改写
原文件。首次使用可通过 `modelship config --storage /models` 设置存储根。

同版本再次执行 `install.sh` 进行重装。安装器完整验证候选 runtime，核对当前 daemon
的 PID/Unix peer 身份、活动任务和 home 独占锁，安全停止后才替换程序；活动任务或未知
IPC 协议使安装失败并保留现有程序。当前 IPC 为 v8，不协商旧协议或盲目发送信号。
重装保留 home/storage、model/task ID、模型字节、节点身份、TLS SPKI、key generation、
peer/endpoint/alias、session、完成回执、pending logout 和可重试 transfer。

当前程序的 journal、任务、删除 intent 和凭证引用在恢复后继续生效。启动恢复顺序为
commit journal、stale task、deletion intent、凭证引用、本地 IPC、listener。首次安装
不开启 listener；已有 `desired_running` 才会按恢复规则恢复服务。

远程登录前核对 `server status --json` 的 node ID 和 TLS SPKI；自签入口传
`--fingerprint`，私有 CA 传 `--ca-file`。远程 pull 的目标存储根必须支持与 copy import
相同的原子 rename；已验证内容发布到 `<storage-root>/local/<64位内容摘要>/` 并可复用
managed object。发送使用 `modelship push MODEL_TARGET REMOTE`，发送端不要求 listener，
接收端使用自己的 storage root。当前格式备份恢复见恢复文档中的静止备份流程。

不要同时运行两个安装器，也不要在 daemon 提交快照时手工替换二进制。

## 固定端口 Docker/Compose

ModelShip 不发布官方容器镜像。以下示例要求 `MODELSHIP_IMAGE` 指向用户构建的 Linux 镜像，
其中当前 V0.4.7 已安装到 `/opt/modelship`。容器必须使用固定监听端口，并同时持久挂载
ModelShip home 与 storage；随机容器端口不会自动更新宿主机端口映射。

先创建宿主目录并使其归容器 UID/GID 所有：

```bash
install -d -m 0700 "$PWD/modelship-home" "$PWD/modelship-storage"
export MODELSHIP_IMAGE=example/modelship:0.4.7
export MODELSHIP_HOME_DIR="$PWD/modelship-home"
export MODELSHIP_STORAGE_DIR="$PWD/modelship-storage"
export MODELSHIP_UID="$(id -u)"
export MODELSHIP_GID="$(id -g)"
export MODELSHIP_PUBLISHED_PORT=8443
```

将下列内容保存为 `compose.yaml`：

```yaml
name: modelship
services:
  modelship:
    image: "${MODELSHIP_IMAGE:?set MODELSHIP_IMAGE}"
    init: true
    read_only: true
    restart: unless-stopped
    user: "${MODELSHIP_UID:-1000}:${MODELSHIP_GID:-1000}"
    entrypoint: ["/opt/modelship/bin/modelship"]
    command: ["server", "start", "--foreground", "--host", "0.0.0.0", "--port", "8443", "--json"]
    environment:
      HOME: /var/lib/modelship
      MODELSHIP_HOME: /var/lib/modelship/home
      MODELSHIP_WORKER_PYTHON: /opt/modelship/lib/modelship/venv/bin/python
    ports:
      - "${MODELSHIP_PUBLISHED_PORT:-8443}:8443"
    volumes:
      - type: bind
        source: "${MODELSHIP_HOME_DIR:?set MODELSHIP_HOME_DIR}"
        target: /var/lib/modelship/home
      - type: bind
        source: "${MODELSHIP_STORAGE_DIR:?set MODELSHIP_STORAGE_DIR}"
        target: /var/lib/modelship/storage
    tmpfs:
      - /tmp:size=64m,mode=1777
    cap_drop: ["ALL"]
    security_opt: ["no-new-privileges:true"]
```

首次启动前，用同一 home/storage 挂载写入 storage 配置；该一次性容器退出后，后台 daemon
也随容器退出，配置仍保留在 home 中：

```bash
docker run --rm --init \
  --user "$MODELSHIP_UID:$MODELSHIP_GID" \
  --volume "$MODELSHIP_HOME_DIR:/var/lib/modelship/home" \
  --volume "$MODELSHIP_STORAGE_DIR:/var/lib/modelship/storage" \
  --env HOME=/var/lib/modelship \
  --env MODELSHIP_HOME=/var/lib/modelship/home \
  --env MODELSHIP_WORKER_PYTHON=/opt/modelship/lib/modelship/venv/bin/python \
  --entrypoint /opt/modelship/bin/modelship \
  "$MODELSHIP_IMAGE" config --storage /var/lib/modelship/storage --json
docker compose -f compose.yaml config >/dev/null
docker compose -f compose.yaml up -d
docker compose -f compose.yaml logs modelship
docker compose -f compose.yaml exec modelship \
  /opt/modelship/bin/modelship server status --json
```

`server status --json` 应显示 host `0.0.0.0`、port `8443` 和 `runtime_state=running`。
备份或更换镜像前先 `docker compose -f compose.yaml down`，并按恢复文档同时备份两个挂载。
不要只挂载 home：managed object、远程 staging 和模型字节位于 storage root。

## 卸载

在解压后的同一发布目录执行：

```bash
./uninstall.sh
./uninstall.sh --prefix /opt/modelship
```

卸载器会确认没有活动任务，停止 daemon，然后删除二进制、worker venv、已安装文档和
安装器添加的 PATH 行。它保留 ModelShip home 中的配置、Registry、日志和所有模型文件。
确认备份后才可由用户自行删除这些数据。

V0.4.7 安装包包含 peer 单段模型名称解析和 push 上传进度显示：接收端确认进度、
速率/ETA，以及准备和提交等待提示。更新时使用原安装前缀，完成后核对
`modelship --version` 与 `modelshipd --version` 均为 0.4.7。
