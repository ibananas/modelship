# 公共构建与安装

本目录只保留从源码生成安装包、验证 CI 产物和使用容器示例所需的文件：

```text
packaging/
  README.md
  document-inputs.txt
  install.sh
  uninstall.sh
  ci-artifact.sh
  examples/
    compose.yaml
    modelship-container-entrypoint.sh
```

构建代码位于 `tools/phase5/build_release.py`，安装验收位于
`tools/phase5/install_e2e.py`。开发依赖和提交要求见[贡献指南](../CONTRIBUTING.md)。

## 构建环境

- 原生 glibc Linux x86_64 或 aarch64，不支持交叉打包或 QEMU 打包验收。
- 使用 [rust-toolchain.toml](../rust-toolchain.toml) 固定的 Rust 版本。
- Python 3.10 或 3.11，以及 C 编译器、链接器、`make` 和常用 Linux 工具。
- 构建时需要访问 Cargo/PyPI 和固定 CPython runtime 下载地址，或提前准备完整依赖缓存。

最终安装包内置带摘要校验的 CPython 3.10 runtime 和锁定 wheel。最终用户安装不需要
宿主 Python，也不访问 PyPI。公开仓库不携带模型权重、二进制安装包、镜像或依赖缓存。

## 构建当前架构

在 Linux 构建主机或 CI 执行：

```bash
make python-install PYTHON=python3
make release PYTHON=python3
make install-e2e PYTHON=python3
```

也可以显式指定与主机一致的目标：

```bash
make release PYTHON=python3 TARGET=x86_64-unknown-linux-gnu
make install-e2e PYTHON=python3 TARGET=x86_64-unknown-linux-gnu
```

ARM64 改用 `TARGET=aarch64-unknown-linux-gnu`，并在原生 ARM64 主机执行。
构建脚本拒绝架构不匹配。面向通用 Linux 分发时，在所支持的最低 glibc 基线环境构建；
包内 `PLATFORM` 记录实际架构和最低 glibc 要求。ARM64 CI 使用固定摘要的 manylinux 镜像。

归档和摘要清单位于：

```text
dist/modelship-<version>-linux-x86_64.tar.gz
dist/modelship-<version>-linux-aarch64.tar.gz
dist/SHA256SUMS
```

一次构建只生成当前架构。`install-e2e` 验证包清单、离线安装、执行、重装与卸载。
归档包含当前用户文档、许可证和第三方依赖清单；目录、可执行文件、普通文件与 symlink
使用固定归档权限。已生成文件不提交 Git，正式分发时上传到仓库的 [Releases](https://github.com/ibananas/modelship/releases) 页面。

CPython runtime 的版本、URL 和 SHA-256 在构建脚本中固定。可以使用提前下载的官方归档：

```bash
make release PYTHON_RUNTIME_ARCHIVE=/path/to/cpython-runtime.tar.gz
```

该参数只替换 runtime 的下载来源，构建仍校验固定摘要。其他构建依赖也必须已经可用，
不能据此认为整个构建阶段完全离线。默认 runtime 缓存为 `build/python-runtime-cache/`。

## CI 产物

GitHub CI 执行 Rust/Python 验证，并在原生 Linux x86_64、aarch64 环境生成安装候选包。
`ci-artifact.sh ARCH` 从 Cargo.toml 读取版本，确认当前架构归档存在且 SHA-256 正确，
再输出 artifact 名称和路径；缺失或摘要不匹配时失败，不用旧版本产物补齐。
CI 上传的是候选包，不会自动创建 GitHub Release。

## 必需文档与干净源码

[document-inputs.txt](document-inputs.txt) 声明 26 份当前文档：20 份现行契约/QA JSON、
5 份用户文档和 1 份当前发布说明。CI 要求它们存在且已纳入 Git：

```bash
python3 tools/phase5/source_inputs.py check --require-git
```

切换版本或契约时同步更新清单、Git 跟踪状态及 `.gitignore` 中的精确白名单；先迁移有效
约束与回归覆盖，再替换旧版本。安装包只复制当前用户指南和发布说明。

可以导出独立源码候选，验证构建没有依赖工作站上的其他资料：

```bash
python3 tools/phase5/source_inputs.py export \
  --destination /tmp/modelship-source-candidate
```

目标目录须不存在且位于源码树之外。新文件须先纳入 Git，或逐个通过 `--extra-input PATH`
声明。导出器记录来源、字节摘要和权限，候选验证不会从原工作站补齐缺失文件。

维护者的 SSH 同步、专用 builder、固定 QA 环境、阶段冻结和发布收据由独立运维资料管理，
不属于公共构建依赖。当前依赖契约中的 `offline_asset` 和验收映射中的环境/结果策略
保留维护者离线缓存与固定 QA 的约束及归档脚本名称；公共构建不调用这些脚本。
依赖版本、checksum、license、工具链及现有产品功能
契约与回归校验继续保留。源码整理或 CI 候选包不代替维护者的正式发布验收。

## 容器示例

固定端口、home/storage 挂载和运行要求见[安装文档](../docs/installation.md)。
仓库不提供官方容器镜像，示例需要用户指定已安装当前 ModelShip 的 Linux 镜像。

容器示例回归保留在 `tools/phase28/`。在具有 Docker Engine 和 Compose v2 的 Linux x86_64
验证主机上，提供已存在且能执行当前二进制的镜像，运行隔离 smoke：

```bash
cargo build --workspace
./tools/phase28/docker-compose-smoke.sh "$PWD" "$PWD/target/debug" YOUR_LOCAL_IMAGE
```

该检查使用 `network=none`，验证固定端口、home/storage 双挂载、只读根文件系统及真实
server/config 输出。Compose 插件和独立的 Compose v2 命令均可使用。
