# 与验收规格对齐的运行环境设计说明

## 产品版本&密级

| 项目 | 内容 |
| --- | --- |
| 产品/组件 | Python UDF JIT 的 Daft 兼容性检查（`src/python_udf_jit/integration/daft_ray/compatibility.py`、`objectref_bridge.py`）与部署环境 |
| 设计范围 | 让捕获层在验收文档锁定的软件版本（Python 3.11.18、Ray 2.48.0、pylance 8.0.1）上通过兼容性检查并生效 |
| 目标版本 | 基线提交 `7055182a29c` 之上，Daft 0.7.2 / Python 3.11.18 或 3.14.3 / Ray 2.48.0 或 2.55.0 |
| 密级 | 内部 |

## 拟制信息

| 项目 | 内容 |
| --- | --- |
| 状态 (Status) | Implemented；未经 python-udf-jit 维护者审查 |
| 作者 (Authors) | Python UDF JIT 项目组 |
| 创建日期 (Created) | 2026-12-21 |
| 相关 Issue | Multica DON-105 |
| 相关设计 | `docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md`、`docs/design/2026-12-21-least-loaded-actor-pool-dispatch.md` |

## 修订记录

| 版本 | 日期 | 修订人 | 修订说明 |
| --- | --- | --- | --- |
| V0.1 | 2026-12-21 | Python UDF JIT 项目组 | 首次提出：与验收规格一致的独立环境，以及与解释器版本无关的 Daft 源码指纹。 |

## Keywords 关键词

Python UDF JIT、验收环境、Python 3.11.18、Ray 2.48.0、pylance 8.0.1、兼容性检查、源码指纹、AST。

## Abstract 摘要

验收文档锁定的软件版本是 Python 3.11.18、Ray 2.48.0、pylance 8.0.1，而此前的实验镜像 `python-udf-jit-volc:u13-stock-ft`
里是 Python 3.14.3、Ray 2.55.0、pylance 7.0.0。本文记录两件事：一是在 204 上建立一个版本与验收规格一致的独立环境，
不改动原有镜像和共享环境；二是查明并解决捕获层在这个版本组合下被兼容性检查拒绝的原因。原因是指纹算法依赖
`ast.dump`，它的输出从 Python 3.13 起发生了变化。改成与解释器版本无关的写法后，同一份 Daft 0.7.2 在两个解释器
上得到相同的指纹。

## 1. 环境的建立

### 1.1 版本来源

| 软件 | 版本 | 来源 |
| --- | --- | --- |
| Python | 3.11.18 | python-build-standalone 的 `cpython-3.11.18+20261215-aarch64-unknown-linux-gnu-install_only`；下载后与 GitHub 发布页给出的摘要核对一致 |
| Daft、Ray、pylance、PyArrow、numpy、py-data-juicer 等 | 见第 2 节 | PyPI 镜像，按 `deploy/benchmark_env_pins.yml` 的版本逐项固定 |
| torch、torchcodec | 2.12.0+cpu、0.14.0+cpu | PyTorch 的 CPU 软件源 |
| fasttext、kenlm | 0.9.3、0.3.0 | 没有对应平台的二进制包，在容器里从源码编译；需要先启用镜像自带的 gcc-toolset-14 |

其余没有列入锁定文件的依赖包沿用原镜像里的版本；其中 scipy 和 scikit-learn 的原版本要求 Python 3.12 以上，
改为由 pip 选择支持 3.11 的版本。

### 1.2 位置与启动方式

环境是一个虚拟环境，放在 `/home/dyf/don102-v1-204/envs/acc311`，在容器里是 `/work/don102/envs/acc311`。它与
实验目录一起挂载进容器，所以没有新增镜像层，也不占用根分区的空间。

启动引导文件 `python-udf-jit-bootstrap.pth` 与原镜像里的作用相同，放在这个环境的 `site-packages` 下。它的写法多了一层
判断：只有 `python_udf_jit` 可以导入时才调用启动引导，因此这个环境也可以用于与 python-udf-jit 无关的程序。

运行管线时把启动命令里的 `python3.14` 换成 `/work/don102/envs/acc311/bin/python`，其余不变。管线用 `sys.executable`
启动子进程和 Ray 的工作进程，它们都使用同一个解释器。

### 1.3 与验收规格仍然不同的地方

| 项目 | 情况 | 影响 |
| --- | --- | --- |
| torchcodec | 已安装，导入失败：基础镜像里没有 FFmpeg 的动态库 | 文本管线不使用 |
| opencv-python 4.13.0.92 | 已安装，导入失败：基础镜像里没有 libGL。原镜像用的是同版本的无界面版 `opencv-python-headless` | 文本管线不使用 |
| samplerate 0.1.0 | 已安装，导入失败：基础镜像里没有 libsamplerate | 文本管线不使用 |
| 锁定文件自身的冲突 | `opencv-python 4.13.0.92` 声明需要 numpy 2 以上，锁定文件同时要求 numpy 1.26.4；原镜像里也有同样的冲突 | 不影响导入 |
| 依赖包的传递依赖 | 验收环境由 conda 建立，这里由 pip 安装，没有列入锁定文件的依赖包版本可能与验收环境不同 | 未逐项核对 |
| 内存数值、管线代码提交、机器负载 | 与 DON-104 的报告相同 | 见使能说明第 9 节 |

## 2. 版本核对

在容器里导入各个包并打印版本，结果如下：

| Python | 3.11.18 |
| Daft | 0.7.2 |
| Ray | 2.48.0 |
| pylance | 8.0.1 |
| PyArrow | 22.0.0 |
| numpy | 1.26.4 |
| py-data-juicer | 1.5.2 |
| av | 17.1.0 |
| transformers | 4.49.0 |
| torch | 2.12.0+cpu |
| pdfplumber | 0.11.10 |
| nltk | 3.10.4 |
| regex | 2026.7.19 |
| librosa | 0.11.0 |
| soxr | 1.1.0 |

fasttext 0.9.3、kenlm 0.3.0、lance-namespace 0.8.6、rosbags 0.11.9、pytesseract 0.3.13 不带版本号属性，版本以
`pip freeze` 的输出为准，与锁定文件一致。镜像自带的工具：ffmpeg、tesseract、pdftoppm 都在系统的可执行路径里。

## 3. 兼容性检查为什么拒绝

`install_default_daft_hooks` 在安装钩子之前做两项检查，两项都依赖 Daft 源码的指纹：

- `validate_daft_compatibility`：Daft 版本、四个函数的参数签名和四个函数的源码指纹
  （`Func.__call__`、`DataFrame.where`、`DataFrame.select`、`DataFrame.with_columns`）。
- `install_daft_objectref_bridge`：Flotilla 的五个函数的参数签名和源码指纹。

指纹由 `callable_fingerprint` 计算：取出函数源码，去掉文档字符串，用 `ast.dump` 转成文本，再计算 SHA-256。
Python 3.13 起 `ast.dump` 默认不再输出取值为空的字段，因此同一份源码在 Python 3.11 和 3.14 上得到不同的文本
和不同的指纹。在 Python 3.11.18 加 Ray 2.48.0 的环境里，两项检查的九个指纹全部不同，钩子被拒绝，原因分别是
`func_fingerprint_mismatch` 和 `objectref_bridge_contract_mismatch`。

Daft 的源码并没有变化，变化的只是指纹算法。

## 4. 改动

### 4.1 与解释器版本无关的指纹

`callable_fingerprint` 改用自己的写法输出语法树：每个节点写出类型名和取值非空的字段，常量写出类型和值。
这种写法在各个 Python 版本上对同一份源码给出相同的文本。

### 4.2 指纹常量

`compatibility.py` 和 `objectref_bridge.py` 里的九个指纹常量换成用新写法计算的值。计算方法是在 204 的容器里
分别用 Python 3.14.3 和 3.11.18 对同一套 Daft 0.7.2 计算九个函数的指纹，两组结果逐项相同，然后取这组值。
Daft 的源码没有变化，所以这组常量仍然只对 Daft 0.7.2 成立。

## 5. 验证

### 5.1 兼容性检查

在 Python 3.11.18、Ray 2.48.0 的环境里，改动之前九个指纹全部与常量不同，`install_default_daft_hooks` 返回
`error objectref_bridge_contract_mismatch`。改动之后 `validate_daft_compatibility` 返回 `compatible`，
钩子在导入 Daft 时安装。同一份代码在 Python 3.14.3、Ray 2.55.0 的环境里的结果相同。

### 5.2 单元测试

在 204 的容器里分别用两个解释器运行 `tests/unit` 下的全部单元测试：

| 环境 | 改动之前 | 改动之后 | 说明 |
| --- | --- | --- | --- |
| Python 3.14.3、Ray 2.55.0 | 638 个，2 个错误 | 649 个，2 个错误 | 新增 11 个测试全部通过；2 个错误在改动之前就有，它们是进程池过滤器的两个测试，在同一进程里跑完全部测试时进程池的子进程异常退出，单独运行这个测试文件时通过 |
| Python 3.11.18、Ray 2.48.0 | 615 个，137 个失败或错误，3 个跳过 | 642 个，138 个失败或错误 | 多出的一个（`test_ratio_filter_stays_a_udf_when_its_switch_is_off`）属于上面那类依赖运行顺序的测试，单独运行时通过 |

Python 3.11 环境里失败或出错的 137 个测试在改动前后相同。它们属于标量 JIT 的前端和执行部分：捕获前端只实现了
CPython 3.14 的字节码，按设计拒绝 Python 3.11；另有一些测试需要 CinderX 编译出的制品，这个环境里没有 CinderX。
这些测试与本管线使用的路径（原生表达式替换、进程池、并查集、写出）无关。

与这条管线相关的五个测试文件（`test_minhash_union_find`、`test_filter_actor_pool`、`test_legacy_batch_native_expression`、
`test_lance_parallel_sink`、`test_actor_pool_dispatch`）共 53 个测试，在两个环境里都全部通过。

### 5.3 管线运行

按验收配置（`cross_arch` 档，168 核，1000 万行）在这个环境里运行文本管线，钩子计数正常：两个过滤器进入进程池，
原生表达式替换计划 8 个，守卫检查 8 次，回退重建 0 次。耗时数据见使能说明第 8 节。

## 6. 限制

- 兼容性检查仍然只针对 Daft 0.7.2。其他版本的 Daft 会被拒绝，这与改动之前相同。
- 这个环境在 204 上只验证了文本管线 `tasks/pipeline_text_fineweb_minhash_lsh_v1.json`。其他管线可能用到第 1.3 节
  里导入失败的三个包。
- 环境是手工建立的，没有写成 Dockerfile。重建时按第 1 节的步骤操作。
