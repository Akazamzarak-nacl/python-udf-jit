# Python UDF JIT 行级过滤器的进程池运行时替换设计说明

## 产品版本&密级

| 项目 | 内容 |
| --- | --- |
| 产品/组件 | Python UDF JIT 启动引导（`src/python_udf_jit/bootstrap.py`）与 Daft 集成层（`src/python_udf_jit/integration/daft_ray/filter_actor_pool.py`） |
| 设计范围 | 在不修改管线仓库的前提下，把管线里逐行执行的 Python 过滤器改为在常驻的进程池里执行 |
| 目标版本 | 基线提交 `7055182a29c` 之上，Daft 0.7.2 / Python 3.14 / Ray |
| 密级 | 内部 |

## 拟制信息

| 项目 | 内容 |
| --- | --- |
| 状态 (Status) | Implemented；未经 python-udf-jit 维护者审查 |
| 作者 (Authors) | Python UDF JIT 项目组 |
| 创建日期 (Created) | 2026-12-17 |
| 相关 Issue | Multica DON-103 |
| 相关设计 | `docs/design/2026-12-15-legacy-batch-udf-native-expression.md`、`docs/design/2026-12-16-minhash-dedup-union-find-hook.md` |

## 修订记录

| 版本 | 日期 | 修订人 | 修订说明 |
| --- | --- | --- | --- |
| V0.1 | 2026-12-17 | Python UDF JIT 项目组 | 首次提出：由环境变量控制的过滤器进程池运行时替换。 |

## Keywords 关键词

Python UDF JIT、启动引导、过滤器、行级 UDF、进程池、actor pool、Daft、Ray、运行时替换。

## Abstract 摘要

Daft 0.7.2 对设置了 `use_process=True` 的 UDF，为每个分区任务启动一个新的 Python 进程；普通的行级 `@daft.func`
在执行该任务的进程里运行，不另起进程。FineWeb 文本管线把语言识别过滤（调用 fastText 模型）和困惑度过滤
（调用 KenLM 模型）设置为 `use_process=True`，长度过滤和字母数字比例过滤没有设置。
于是清洗和过滤这一段的大部分时间花在为这两个过滤器反复启动进程、重新导入库和重新加载模型上，
替换 mapper 的 Python 计算并不能缩短它。
本文说明一个可选的运行时替换：设置 `UDFJIT_FILTER_ACTOR_POOL=1` 后，启动引导在管线导入
`runner.pipeline_builder` 时替换它的过滤器工厂函数，使过滤器改为带常驻进程池的批式 UDF。
每一行仍然交给原来的过滤函数，保留的行不变。

# 1 背景

在 204 上用 `cross_arch` 的 42 核适配版运行 10 万行数据，打开全部原生表达式替换后，清洗和过滤这一段
仍然是 64.5 秒（优化前 60.5 秒）。对这一段按秒采样进程状态，可以看到两个阶段：

| 阶段 | 优化前 | 打开全部原生表达式替换后 | 采样到的情况 |
| --- | --- | --- | --- |
| mapper 阶段 | 约 27 秒 | 约 13 秒 | 一个协调进程占满一个核，另有少量短命的 Python 工作进程 |
| 过滤器阶段 | 约 24 秒 | 约 45 秒 | 先后两三批、每批二十多个新启动的 Python 工作进程，每个占用 3 到 4 GB 内存 |

替换 mapper 只缩短了第一个阶段。第二个阶段与 mapper 无关：Daft 的 `UdfHandle` 为每个 `use_process=True` 的
UDF 任务启动一个 `daft.execution.udf_worker` 子进程（`daft/execution/udf.py`），任务结束进程即退出。
每个新进程都要重新导入库，过滤器函数第一次被调用时还要重新加载 fastText 或 KenLM 模型。
这两次采样中过滤器阶段相差约 20 秒，比 mapper 阶段节省的十几秒还大，所以这一段的总耗时没有下降。

哪一种 UDF 会另起进程，用一个小实验做过核对（Ray 运行器，16 行数据分成 8 个分区，UDF 返回所在进程的进程号）：

| UDF 的写法 | 用到的进程数 |
| --- | --- |
| 行级 `@daft.func`，不设置 `use_process` | 1 |
| 行级 `@daft.func`，设置 `use_process=True` | 8，每个分区一个 |
| 批式 `@daft.udf`，不设置 `use_process` | 1 |
| 批式 `@daft.udf`，设置 `use_process=True` 和 `concurrency=2` | 2 |

这些数字来自一次实验，只用来区分四种写法。管线的结果文件记录了每个过滤器的执行方式：语言识别过滤和困惑度过滤
是 `use_process`，长度过滤和字母数字比例过滤是 `row`。管线仓库的基线说明把四个过滤器都写成“每个分区起一个子进程”，
与结果文件的记录不完全一致，以结果文件为准。

# 2 方案

| 改动 | 文件 | 作用 |
| --- | --- | --- |
| 过滤器进程池 | `src/python_udf_jit/integration/daft_ray/filter_actor_pool.py` | 把过滤函数包装成带进程池的批式 UDF；判断哪些过滤器应该保留行级形式 |
| 接入启动引导 | `src/python_udf_jit/bootstrap.py` | `UDFJIT_FILTER_ACTOR_POOL=1` 时，为 `runner.pipeline_builder` 登记导入后钩子 |
| 诊断计数 | `src/python_udf_jit/integration/daft_ray/columnar.py` | 增加 `filter_actor_pool_udfs` |

管线用 `runner/pipeline_builder.py` 中的 `_make_filter_udf` 构造每一个过滤器：一个行级 `@daft.func`，
函数体是把文本原样交给过滤函数。替换后的工厂函数返回一个批式 `@daft.udf`，设置 `use_process=True` 和
`concurrency=UDFJIT_FILTER_ACTOR_POOL_SIZE`（默认 5）。Daft 为它维持一个进程池，进程在阶段内常驻，
模型只在每个进程里加载一次。包装函数把每个元素原样、按顺序交给原来的过滤函数，空值也一样，
所以每一行的结果与行级形式相同。

能被捕获层替换成原生表达式的过滤器（需要同时设置 `UDFJIT_COLUMNAR`，例如文本长度过滤）不进入进程池，
保留管线原来的行级形式，由捕获层做原生替换。

# 3 开关与命名

| 对象 | 名称 | 说明 |
| --- | --- | --- |
| 环境变量 | `UDFJIT_FILTER_ACTOR_POOL` | 值为 `1` 时生效 |
| 环境变量 | `UDFJIT_FILTER_ACTOR_POOL_SIZE` | 每个过滤器进程池的进程数，默认 5 |
| 目标模块 | `runner.pipeline_builder` | 管线仓库中构造过滤器的模块 |
| 目标函数 | `_make_filter_udf` | 被替换的过滤器工厂函数 |
| 替换函数 | `make_batch_filter_udf` | 位于 `python_udf_jit.integration.daft_ray.filter_actor_pool` |
| 引导入口 | `install_filter_actor_pool_hook()` | 位于 `python_udf_jit.bootstrap` |
| 诊断字段 | `filter_actor_pool_udfs` | 进入进程池的过滤器个数 |

# 4 约束

- 开关遵循 `UDFJIT_MODE`，只在 `auto` 模式生效。
- 过滤器进程池的进程数与 mapper 进程池的进程数相加，不能超过集群的 CPU 预算，否则 Daft 报
  `UDF actors failed to start within 120 seconds`。打开全部原生表达式替换后，这条管线还剩 2 个 mapper 进程池
  （10 个进程），4 个过滤器进程池各 5 个进程时合计 30 个，在 42 核上可以运行。
  不打开原生表达式替换时，7 个 mapper 进程池已经占用 35 个进程，过滤器进程池设为 5 会让启动失败；
  设为 1 可以运行，但三个耗时的过滤器各自只有一个进程，这一段反而变成约 101 秒。
  因此这个开关应当与原生表达式替换一起使用。
- 管线作者记录过：过滤器作为计划里第一个 actor 阶段时，`where(actor_udf)` 会挂起。本次只在
  “mapper 进程池位于过滤器之前”的管线上做过验证。

# 5 验证

## 5.1 单元测试

`tests/unit/integration/daft_ray/test_filter_actor_pool.py` 共 9 个测试，在 204 的容器里（Daft 0.7.2）全部通过：

- 行级形式与进程池形式对同一批数据（含有空值和空字符串）保留的行相同；
- 每构造一个进入进程池的过滤器，诊断计数加一；
- 开关只在 `auto` 模式生效；进程数默认值与非法取值的处理；
- 只替换目标函数；模块没有目标函数时不做改动；
- 能被原生替换的过滤器保留管线原来的工厂函数；未设置 `UDFJIT_COLUMNAR` 时没有过滤器被保留；
- 启动引导只在 `auto` 模式登记钩子。

同一目录下原有的测试全部通过（205 个）；`test_language_helper` 的收集错误在基线中已经存在。

## 5.2 端到端

统一入口、`cross_arch` 的 42 核适配版、10 万行数据，下表是各次运行的平均值。

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 归组 |
| --- | --- | --- | --- | --- |
| 优化前（关闭捕获层） | 2 | 406.1 秒 | 60.5 秒 | 325.7 秒 |
| 全部原生表达式替换 + 并查集归组 | 3 | 77.0 秒 | 64.5 秒 | 0.6 秒 |
| 再加上过滤器进程池 | 3 | 45.6 秒 | 33.2 秒 | 0.6 秒 |

加上过滤器进程池后，清洗和过滤从 64.5 秒降到 33.2 秒，整体比优化前快 8.9 倍。
生效的原生表达式替换计划仍是 6 个，进入进程池的过滤器是 3 个（字母数字比例、语言识别、困惑度），
长度过滤保持原生替换。五次运行（优化前 2 次、优化后 3 次）的输出相同。

# 6 局限

1. 替换依赖管线模块 `runner.pipeline_builder` 的函数名。管线改变这个约定时，替换不再生效，管线按原样运行。
2. 只在 10 万行数据、42 核适配版上测量过（优化后 3 次）。
3. 管线作者记录的挂起情形没有在本次复现，也没有验证“过滤器是第一个 actor 阶段”的情况。
4. 改动未经 python-udf-jit 维护者审查。

# 7 依据

- 代码：python-udf-jit 分支 `feat/batch-udf-native-expression-and-minhash-union-find`。
- Daft 0.7.2：`daft/execution/udf.py` 中的 `UdfHandle`。
- 管线：volc_operator_sim 提交 `8bd1ac5fe410`，`runner/pipeline_builder.py` 中的 `_make_filter_udf`。
- 需求与实验记录：Multica DON-103。
