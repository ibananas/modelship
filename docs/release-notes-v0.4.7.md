# ModelShip V0.4.7

V0.4.7 将已验收的 peer 模型目标解析修复和 push 上传进度显示纳入 Linux x86_64 与 aarch64
安装包。此前交付的 V0.4.6 归档不含这两项改动。

## peer 模型目标解析

peer 冒号简写与显式远端入口统一使用 `MODEL_TARGET`，支持单段名称、两段名称、完整模型 ID
以及名称加 64 位内容摘要。例如：

```bash
modelship pull gpu-19:Fun-ASR-Nano-2512
modelship pull Fun-ASR-Nano-2512 --remote gpu-19
modelship pull gpu-19:Qwen/Qwen3-0.6B
```

Hub 的模型引用规则保持原样。旧 `REMOTE/NAMESPACE/REPOSITORY` peer 斜杠简写已由冒号写法
替代；域名或带端口 endpoint 继续使用显式 `--remote`。

## push 上传进度

```bash
modelship push google/embeddinggemma-2 --remote gpu-19
modelship task --task-id TASK_ID --watch
modelship task --task-id TASK_ID --retry
```

前台 push、独立 watch 和 retry 共享总体进度、文件确认数、当前文件、有效速率和上传 ETA。
总体按接收端持久确认字节推进，已有 durable offset 计入累计确认量，不计入本轮上传吞吐。
文件明细最多 5 行，动态区最多 8 行；分页只影响明细，不改写全局进度。

准备导出和等待接收端校验/提交期间，TTY 持续显示阶段动画与本次观察耗时。
上传 100% 后仍须取得真实提交回执才报告成功；速度和 ETA 不包含提交等待。
普通日志输出限频摘要，JSON/JSONL 保留完整机器快照及分页标识。

## manifest 分页修复

修复接收端在 manifest 尚未收齐时提前返回局部 durable offset、导致多页模型推送被客户端
拒绝的问题。接收端在清单冻结前返回空偏移页，冻结后按既有规则提供恢复偏移。
这项修复需要接收端也更新到 V0.4.7；持久化、重试、取消和提交规则保持原样。

## 更新与兼容性

使用原安装前缀执行新包中的安装器，更新 CLI 和 daemon，然后核对二者版本：

```bash
./install.sh --prefix /opt/modelship
modelship --version
modelshipd --version
```

默认安装前缀为 `~/.local` 时直接执行 `./install.sh`。安装器确认没有活动任务并安全停止现有
daemon 后替换程序；安装后版本应为 0.4.7，避免 PATH 仍指向另一个安装前缀。

本轮不改变 IPC v8、config schema v3、Registry、remote API v1、output v2、model_list v3、
worker 协议或模型存储布局。沿用统一 `--remote`、登录联动默认来源、peer 冒号简写和接收端
短文件检查点修复；普通 `--retry` 按接收端已确认偏移续传，`--fresh` 从新任务重新开始。

安装包继续内置 CPython 3.10.20 和锁定 wheel，安装无需宿主 Python 或访问 PyPI。
依赖、工具链、固定离线 QA 环境及 glibc Linux 双架构支持范围保持不变。
