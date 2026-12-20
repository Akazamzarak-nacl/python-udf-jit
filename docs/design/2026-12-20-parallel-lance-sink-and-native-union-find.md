# 验收规模下文本产线的并行 Lance 写出与并查集归组设计说明

## 产品版本&密级

| 项目 | 内容 |
| --- | --- |
| 产品/组件 | Python UDF JIT 启动引导（`src/python_udf_jit/bootstrap.py`）与 Daft 集成层（`src/python_udf_jit/integration/daft_ray/`） |
| 设计范围 | 不修改管线仓库，在验收配置下缩短文本产线最后一步的 Lance 写出和去重的连通分量传播 |
| 目标版本 | 基线提交 `7055182a29c` 之上，Daft 0.7.2 / Python 3.14 / Ray |
| 密级 | 内部 |

## 拟制信息

| 项目 | 内容 |
| --- | --- |
| 状态 (Status) | Implemented；实验性，未经 python-udf-jit 维护者审查 |
| 作者 (Authors) | Python UDF JIT 项目组 |
| 创建日期 (Created) | 2026-12-20 |
| 相关 Issue | Multica DON-104（接续 DON-103） |
| 相关设计 | `docs/design/2026-12-16-minhash-dedup-union-find-hook.md`、`docs/design/2026-12-17-filter-actor-pool.md` |

## 修订记录

| 版本 | 日期 | 修订人 | 修订说明 |
| --- | --- | --- | --- |
| V0.1 | 2026-12-20 | Python UDF JIT 项目组 | 首次提出：按验收配置测量各阶段耗时，新增多进程并行的 Lance 写出，让并查集在管线本地传播的配置下也生效，记录清洗和过滤一段的定位结论和一次未采用的尝试。 |

## Keywords 关键词

Python UDF JIT、启动引导、Lance、数据写出、并查集、MinHash、连通分量、actor 池、Daft、Ray、验收规模。

## Abstract 摘要

在验收配置下用 1000 万行数据测量文本产线，时间主要花在三处：清洗和过滤、文本切分加写出 Lance、连通分量传播。
本文说明两项运行时改动和一项定位结论。按验收配置交替运行 4 对，端到端平均从关闭捕获层的 904.2 秒降到 522.9 秒，少 42.2%。

1. 写出 Lance 原本由一个进程串行完成，占了整条管线近三成的时间。新增开关 `UDFJIT_LANCE_SINK_WORKERS`，把每个分区的写出分给多个单线程进程并行完成，最后仍由 Daft 一次提交。这一步从约 359 秒降到约 104 秒，输出逐行一致。
2. 验收配置下，管线在自己的本地子进程里做连通分量传播，原先的并查集开关在这个配置下不起作用。现在同一开关在这种配置下也生效，传播从约 115 秒降到约 51 秒，输出逐行一致。
3. 清洗和过滤一段的尾部只有少数进程在工作。原因是 Daft 0.7.2 把每个分区随机交给进程池里的一个进程，分区数和进程数相同时，负载天然不均。用批大小把分区拆小的尝试会让下游的分区数成倍增加，整体反而变慢，没有采用。

## List of abbreviations 缩略语清单

| 缩略语 | 英文全称 | 中文名 |
| --- | --- | --- |
| UDF | User-Defined Function | 用户自定义函数 |
| LSH | Locality-Sensitive Hashing | 局部敏感哈希 |
| IPC | Inter-Process Communication | 进程间通信 |

# 1 背景

验收文档 `baselines/v1/cases/kunpeng950/BM-TXT-02.md` 规定的运行方式是：`cross_arch` 档，168 核，168 个分区，带调优参数。
其中 `VOLC_DEDUP_NATIVE_PROPAGATION=1`（连通分量传播在本地子进程里执行）和 `LANCE_CPU_THREADS=1`（Lance 每个进程只用一个线程）
与本文直接相关。

2026-12-20 在 204 上按这份配置用 1000 万行数据重新测量上一轮的最优配置（8 项原生表达式替换加过滤器进程池）。
每 5 秒对容器内的进程采样一次，按进程类型统计处理器占用和磁盘写出。这一次 204 上其他任务的负载偏高，端到端 934.2 秒。

| 阶段 | 耗时（秒） | 占比 | 采样看到的情况 |
| --- | --- | --- | --- |
| 清洗和过滤 | 413.4 | 44.3% | 后半段只有 2 到 4 个进程在工作 |
| 文本切分加写出 Lance | 372.1 | 39.8% | 见下文 |
| 连通分量传播 | 116.9 | 12.5% | 一个子进程，平均约 12 个核 |
| MinHash 签名 | 18.6 | 2.0% | |
| LSH 分桶 | 6.3 | 0.7% | |
| Ray 初始化 | 6.9 | 0.7% | |

“文本切分加写出 Lance”是管线自己的一个计时项，包含三部分：

- 文本切分约 60 秒。这一步在 21 个进程的 actor 池里执行，平均占用 20 到 30 个核。
- 写出 Lance 约 270 秒。这段时间只有 1 个进程在工作，占 1.1 个核，写出速度约 61 MB/s，输出 18.2 GiB、169 个文件。
- 其余 30 到 40 秒是连接和执行计划准备。

文本切分只占 60 秒左右，并且已经并行执行，本文没有为它做等价替换。时间最长的是写出 Lance，这是第 3 节的处理对象。

# 2 Daft 0.7.2 如何写出 Lance

以下是阅读 Daft `v0.7.2` 源码（提交 `a561cca`）确认的事实：

- Daft 没有用 Rust 实现的 Lance 写出。`DataFrame.write_lance` 挂接一个用 Python 实现的数据接收器（sink，
  `daft/io/lance/lance_data_sink.py` 中的 `LanceDataSink`）：每收到一个微分区，就调用一次 `lance.fragment.write_fragments`，
  全部写完后在 `finalize` 里用 `LanceOperation.Overwrite` 和 `LanceDataset.commit` 提交一个版本。
- 写出接收器对微分区逐个处理：`WriteSink::max_concurrency()` 返回 1（`src/daft-local-execution/src/sinks/write.rs`）。
  在本管线上，最后一步只有一个任务，所以 169 个微分区由同一个进程一个接一个地写出。
- Lance 的编码使用进程内的线程池，线程数由 `LANCE_CPU_THREADS` 决定，每个进程只读取一次。验收配置把它设为 1。

在 204 的容器里做了对照：把 16 个真实分区的数据分别用 1、4、8、16 个线程写出，耗时都是 29 秒左右，与串行相同。
所以增加线程没有用，并行只能来自多个进程，每个进程仍然只用一个线程。

# 3 并行写出 Lance

## 3.1 方案

| 改动 | 文件 | 作用 |
| --- | --- | --- |
| 并行写出 | `src/python_udf_jit/integration/daft_ray/lance_parallel_sink.py` | 把一次 `write_fragments` 调用拆成多片，交给多个进程写出 |
| 接入启动引导 | `src/python_udf_jit/bootstrap.py` | `UDFJIT_LANCE_SINK_WORKERS` 为 2 及以上时，为 `lance.fragment` 登记导入后钩子 |

启动引导在 `lance.fragment` 被导入后，把模块里的 `write_fragments` 换成一个分发函数。分发函数收到
`pyarrow.Table` 时按下面的步骤处理，其余情况原样交给原函数：

1. 按 `UDFJIT_LANCE_SINK_MIN_ROWS`（每片最少行数）把表切成若干片，片数不超过 `UDFJIT_LANCE_SINK_WORKERS`。
   每片的行数相差不超过 1，各片按原顺序排列。
2. 每一片以 Arrow IPC 流的形式写入一块共享内存，只复制一次。系统没有共享内存可用时，改为直接传递字节。
3. 把每一片交给进程池里的一个进程。进程池用 `forkserver` 方式启动，池里的进程在第一次用到时创建，之后一直保留。
4. 工作进程把共享内存里的表读出来（不复制数据），调用本进程中未被替换的 `write_fragments`，参数与原调用完全相同，
   返回这一片的片段信息。
5. 分发函数按片的顺序把结果拼成一个列表返回。调用它的 `LanceDataSink` 随后照常提交版本。

工作进程继承所在任务的处理器亲和性，所以它们只在作业允许的处理器范围内运行。`LANCE_CPU_THREADS=1` 对每个工作进程
仍然有效。

## 3.2 接口与命名

| 对象 | 名称 | 说明 |
| --- | --- | --- |
| 环境变量 | `UDFJIT_LANCE_SINK_WORKERS` | 写出进程数。不设置、小于 2 或不是整数时不启用 |
| 环境变量 | `UDFJIT_LANCE_SINK_MIN_ROWS` | 每片最少行数，不设置时为 4096 |
| 目标模块 | `lance.fragment` | pylance 的写出入口 |
| 目标函数 | `write_fragments` | 被替换的函数 |
| 分发函数 | `parallel_write_fragments(write, data, workers, min_rows, dataset_uri, **kwargs)` | 切片、分发、拼接 |
| 工作进程入口 | `_writer_process(spec)` | 在工作进程里写出一片 |
| 安装函数 | `install_parallel_lance_sink(module)` | 模块里没有这个函数时不做改动，返回 `False` |
| 卸载函数 | `uninstall_parallel_lance_sink(module)` | 恢复原函数 |
| 引导入口 | `install_parallel_lance_sink_hook()` | 位于 `python_udf_jit.bootstrap` |
| 统计文件 | `lance-sink-<进程号>.json` | 设置了 `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` 时，记录调用次数、片数、传输和等待时间 |

## 3.3 语义与约定

- 行、行的顺序、表结构和 Lance 版本号不变：每一片内部保持原顺序，片与片之间也保持原顺序，提交仍由 Daft 完成。
- 每个微分区变成最多 N 个片段。验收数据在 N=8、每片最少 1024 行时，输出从 169 个文件变成 1352 个文件。
  这是与不启用时唯一的差别。
- 以下调用不做拆分，直接交给原函数：数据不是 `pyarrow.Table`；带了进度回调或要求返回事务；`dataset_uri` 之后
  还有位置参数；表的行数不足两片。
- 某一片写出失败时，异常从工作进程传回分发函数，任务失败，管线报错退出。不会出现只写了一部分却报告成功的情况。
- 开关遵循 `UDFJIT_MODE`，只在 `auto` 模式生效。不启用时不登记钩子，也不导入 Lance。

# 4 并查集在本地传播配置下生效

## 4.1 背景

`2026-12-16-minhash-dedup-union-find-hook.md` 设计的替换以 `runner.minhash_lsh.propagate_min_labels` 为目标。
验收配置设置了 `VOLC_DEDUP_NATIVE_PROPAGATION=1`，这时管线调用的是 `runner.native_propagation.propagate_in_native_subprocess`：
它把桶表和标签表写成文件，启动一个 `UDFJIT_MODE=off` 的子进程，在子进程里用同一个标签传播算法计算。
所以原先的并查集开关在验收配置下没有被调用。

## 4.2 方案

同一个开关 `UDFJIT_MINHASH_UNION_FIND=1` 现在另外为 `runner.native_propagation` 登记一个导入后钩子，
把 `propagate_in_native_subprocess` 换成 `propagate_in_native_union_find`。新函数的参数和返回值与原函数相同
（返回标签表和统计），它直接在管线进程里调用已有的 `propagate_min_labels_union_find`，不再写文件，也不启动子进程。
原来针对 `runner.minhash_lsh` 的钩子保留不变，所以在两种传播配置下并查集都能生效。

另外把排序分组改为逐段排序：桶表有“文档数 × 段数”行，原来对全部行按（段号，桶编号）做一次字典序排序，
现在对每一段分别排序，结果相同。1000 万篇文档、7993 万行时，排序分组的耗时从 34.7 秒降到 20.0 秒，
并查集总共用时从 65.8 秒降到 51.5 秒（各 1 次运行）。

## 4.3 接口与命名

| 对象 | 名称 | 说明 |
| --- | --- | --- |
| 目标模块 | `runner.native_propagation` | 管线仓库中本地传播的实现 |
| 目标函数 | `propagate_in_native_subprocess` | 被替换的函数 |
| 替换函数 | `propagate_in_native_union_find` | 位于 `python_udf_jit.integration.daft_ray.minhash_union_find` |
| 安装函数 | `install_union_find_native_propagation(module)` | 模块里没有这个函数时不做改动，返回 `False` |
| 引导入口 | `install_minhash_union_find_native_hook()` | 位于 `python_udf_jit.bootstrap`，与原有钩子共用开关 |

结果文件里 `propagation_backend` 的值是 `union_find`，`propagation_rounds` 是 1，另有 `union_find_` 开头的统计字段。

# 5 清洗和过滤一段的定位结论

## 5.1 现象

采样显示，这一段开始后并行的进程数逐步上升到 120 个左右，随后下降；后半段只有 2 到 9 个进程在工作，
其中 5 到 9 个进程各自连续工作了 150 到 290 秒，直到这一段结束。两种配置（带不带第 3、4 节的改动）的采样结果相同。

## 5.2 各分区的代价是均匀的

在容器里用管线自己的两个过滤函数（语言识别、困惑度），按与管线相同的 168 个连续行块逐行处理输入数据，每个行块约 5.9 万行：

| 过滤器 | 每个行块的 CPU 时间 | 最大与中位数之比 | 合计 |
| --- | --- | --- | --- |
| 语言识别（fastText） | 12.7 到 16.0 秒，中位数 14.2 秒 | 1.1 | 2381 秒 |
| 困惑度（KenLM） | 36.2 到 46.1 秒，中位数 41.0 秒 | 1.1 | 6924 秒 |

单个文档最慢 0.085 秒。所以尾部不是由个别分区特别昂贵造成的。

## 5.3 原因：分区被随机分配给进程

Daft `v0.7.2` 的 `DistributedActorPoolProjectOperator`（`src/daft-local-execution/src/intermediate_ops/distributed_actor_pool_project.rs`）
为每个任务创建一个实例，计数器从一个随机值开始；每个分区（没有设置批大小时就是整个分区）通过
`counter.fetch_add(1) % actor_handles.len()` 交给进程池里的一个进程，之后一直由这个进程处理。
168 个分区随机落到 168 个进程上，相当于把 168 个球随机放进 168 个箱子：有的进程分到 4 到 5 个分区，
依次处理，有的进程一个也分不到。困惑度过滤每个分区约 41 秒，分到 5 个分区的进程就要连续工作约 205 秒，
这就是采样里连续工作 150 到 290 秒的进程。两个过滤器进程池一共 336 个进程，平均只有约 60 个在工作。

这回答了上一轮没有查清的问题：进程池只用了分配给它的一部分处理器，是因为负载分配不均，而不是处理器被限制。
python-udf-jit 和 Daft 都没有对进程做处理器绑定或限额，`UDFJIT_FILTER_ACTOR_POOL_CPUS` 只是调度时占用的份额。

## 5.4 一次没有采用的尝试：用批大小拆小分区

给过滤器 UDF 设置 `batch_size=4096` 后，每个分区被切成约 15 个批次，由进程池轮流处理。实测（1 次）：

| 阶段 | 不设批大小（同一时段的另一组运行） | 批大小 4096 |
| --- | --- | --- |
| 清洗和过滤 | 309.2 到 392.6 秒 | 283.3 秒 |
| MinHash 签名 | 18.5 到 19.8 秒 | 28.0 秒 |
| LSH 分桶 | 6.3 到 6.4 秒 | 49.4 秒 |
| 连通分量传播（并查集） | 65.8 秒 | 88.7 秒 |
| 文本切分加写出 Lance | 104.7 到 124.2 秒 | 625.8 秒 |
| 端到端 | 532.4 到 645.1 秒 | 1082.2 秒 |

清洗和过滤确实缩短了，采样里并行的进程数最高达到 173 个。但 Daft 把每个批次的结果作为一个单独的分区向下传递，
这一段结束时分区从 168 个变成约 2580 个。后面的每一步都要处理更多、更小的分区：分桶、传播变慢，写出 Lance 时
微分区从 169 个变成 2577 个，而写出是一个接一个进行的，总时长增加了 5 倍。整体反而变慢，所以这个做法没有采用，
对应的代码也没有保留。

要让这一段明显变快，需要在过滤器之后把分区合并回原来的数量，这需要改动管线代码或 Daft 的执行计划，不在本次范围内。

# 6 验证

## 6.1 单元测试

新增 `tests/unit/integration/daft_ray/test_lance_parallel_sink.py`（8 个测试），扩充 `tests/unit/integration/daft_ray/test_minhash_union_find.py`。
在 204 的容器里（Daft 0.7.2、pylance 7.0.0）运行，全部通过：

- 并行写出：切片的边界和覆盖范围；并行写出的行、顺序、表结构、存储版本与串行写出相同；小于最小行数的表不拆分；
  开关关闭、数据不是表、带进度回调、带位置参数时原样转交；安装和卸载；启动引导按开关登记钩子。
- 并查集：本地传播入口返回的标签与参考的标签传播一致；逐段排序与字典序排序的分组结果相同；
  本地传播入口的安装和启动引导。

全量单元测试的结果见第 6.3 节。

## 6.2 输出一致性

对每次运行的 Lance 输出逐行计算摘要（文档编号加文本），再按与顺序无关的方式求和。第 6.3 节交替对比的 8 次运行
（关闭捕获层 4 次、本轮配置 4 次），以及此前带第 3、4 节改动的 4 次 1000 万行运行，行数都是 9,448,043，
逐行摘要的合计值都相同，也与关闭捕获层时相同。

## 6.3 全量单元测试与端到端交替对比

在 204 的容器里对最终代码运行全部单元测试：638 个通过。另有 1 个测试（`test_language_helper`）因为没有找到夹具而无法
运行，这个问题在基线中已经存在，与本次改动无关，统计时把它排除。

端到端对比在 204 上按验收配置进行，1000 万行，两种配置交替运行 4 对。每次运行前后记录 204 的 1 分钟平均负载：
关闭捕获层的 4 次运行开始前是 4.6、13.3、14.1、16.5，本轮配置的 4 次运行开始前是 7.7、13.1、13.8、16.0。
下表是各次的平均值，括号里是 4 次运行的范围。

| 阶段 | 关闭捕获层 | 上一轮最优配置 | 本轮配置 | 本轮相对关闭捕获层 |
| --- | --- | --- | --- | --- |
| 清洗和过滤 | 399.8 秒（373.7 到 412.5） | 357.7 秒 | 335.1 秒（310.7 到 363.8） | 少 16.2% |
| MinHash 签名 | 17.4 秒 | 约 18 秒 | 19.3 秒（17.9 到 21.1） | 多 1.9 秒 |
| LSH 分桶 | 6.2 秒 | 约 6 秒 | 6.2 秒 | 不变 |
| 连通分量传播 | 114.5 秒（108.9 到 118.8） | 约 116 秒 | 51.0 秒（50.1 到 51.9） | 少 55.4% |
| 文本切分加写出 Lance | 359.2 秒（357.7 到 361.3） | 约 365 秒 | 104.4 秒（92.0 到 119.6） | 少 70.9% |
| Ray 初始化 | 7.1 秒 | 7.1 秒 | 6.9 秒 | 不变 |
| 端到端 | 904.2 秒（872.4 到 924.0） | 870.2 秒 | 522.9 秒（498.7 到 538.8） | 少 42.2% |

“关闭捕获层”是 `UDFJIT_MODE=off`。“上一轮最优配置”是 8 项原生表达式替换加过滤器进程池（每池 168 个进程，
每进程 0.375 个处理器），数据取自 2026-12-20 白天的 7 次运行，没有参与这次的交替对比，其中的分阶段数值是约数。
“本轮配置”在上一轮最优配置的基础上加上 `UDFJIT_MINHASH_UNION_FIND=1`、`UDFJIT_LANCE_SINK_WORKERS=8`、
`UDFJIT_LANCE_SINK_MIN_ROWS=1024`。

- 逐对比较，端到端分别从 872.4 秒降到 519.5 秒（少 40.4%）、924.0 秒降到 534.6 秒（少 42.1%）、
  916.6 秒降到 538.8 秒（少 41.2%）、904.0 秒降到 498.7 秒（少 44.8%）。
- 与上一轮最优配置相比（两者不在同一组交替对比中），端到端从 870.2 秒降到 522.9 秒，少 39.9%。
  其中切分与写出少约 260 秒，传播少约 65 秒。
- 本轮配置下各阶段的占比：清洗和过滤 64.1%，文本切分加写出 20.0%，连通分量传播 9.8%，
  MinHash 签名 3.7%，LSH 分桶 1.2%，Ray 初始化 1.3%。清洗和过滤成了最大的一段。
- 验收文档记录的端到端耗时是 846.7 秒；本轮配置比它少 38.2%，但两者的内存数值、软件版本和机器负载不同，
  不能直接相减。

# 7 与验收文档不一致的地方

以下各项都与验收文档不同，供对照结果时参考：

- 内存数值：验收文档是 1344 GiB 内存、600 GiB 对象存储。204 整机只有 753 GiB，运行时把档位里的 `total_gb` 设为 340、
  `object_store_gb` 设为 250，容器内存上限 340 GiB。其余参数不变。
- 软件版本：容器里是 Python 3.14.3、Ray 2.55.0、pylance 7.0.0；验收文档是 Python 3.11.18、Ray 2.48.0、pylance 8.0.1。
- 管线代码：取自远端 master 分支的 `8bd1ac5fe410`；验收文档记录的提交 `c2fbd71` 不在公开仓库里。
- 输出文件数：启用并行写出后是 1352 个文件，不启用时是 169 个。行数和内容相同。
- 204 是共享机器，运行期间有其他任务，每次运行前后的负载都做了记录。
- 204 开机时预留了 376 GiB 大页内存，运行期间临时调小到 20000 个页，结束后调回；启动配置没有改动。

# 8 局限

1. 并行写出只在 `DataFrame.write_lance` 没有附加参数的调用方式上验证过，也就是本管线使用的 `mode="overwrite"`。
2. 并行写出依赖 Daft 通过 `lance.fragment.write_fragments` 写出片段这一实现方式，以及 pylance 的这个函数名。
   两者之一改变时，钩子不起作用，写出回到串行，结果仍然正确。
3. 工作进程把表读进来时必须能使用共享内存。容器的共享内存上限需要容纳同时在途的片。
4. 清洗和过滤一段的负载不均没有解决（见第 5 节）。
5. 端到端测量只在 204 这一台机器、1000 万行数据上进行；机器上的其他任务会造成明显的波动。
6. 改动未经 python-udf-jit 维护者审查。

# 9 依据

- 代码：python-udf-jit 分支 `feat/batch-udf-native-expression-and-minhash-union-find`；
  `src/python_udf_jit/bootstrap.py`、`src/python_udf_jit/integration/daft_ray/lance_parallel_sink.py`、
  `src/python_udf_jit/integration/daft_ray/minhash_union_find.py`。
- Daft：`v0.7.2`，`daft/io/lance/lance_data_sink.py`、`src/daft-local-execution/src/sinks/write.rs`、
  `src/daft-local-execution/src/intermediate_ops/distributed_actor_pool_project.rs`。
- 管线：volc_operator_sim 提交 `8bd1ac5fe410`，`runner/pipeline_builder.py`、`runner/native_propagation.py`、
  `runner/minhash_lsh.py`、`ops/datajuicer_official_text_ops.py`。
- 验收文档：`baselines/v1/cases/kunpeng950/BM-TXT-02.md`。
- 需求与实验记录：Multica DON-104。
