# Python UDF JIT MinHash 去重归组的并查集运行时替换设计说明

## 产品版本&密级

| 项目 | 内容 |
| --- | --- |
| 产品/组件 | Python UDF JIT 启动引导（`src/python_udf_jit/bootstrap.py`）与 Daft 集成层（`src/python_udf_jit/integration/daft_ray/`） |
| 设计范围 | 在不修改管线仓库的前提下，把 MinHash 去重的归组步骤在运行时换成并查集 |
| 目标版本 | 基线提交 `7055182a29c` 之上，Daft 0.7.2 / Python 3.14 / Ray |
| 密级 | 内部 |

## 拟制信息

| 项目 | 内容 |
| --- | --- |
| 状态 (Status) | Implemented；未经 python-udf-jit 维护者审查 |
| 作者 (Authors) | Python UDF JIT 项目组 |
| 创建日期 (Created) | 2026-12-16 |
| 相关 Issue | Multica DON-103、DON-104 |
| 相关设计 | `docs/design/2026-12-15-legacy-batch-udf-native-expression.md`、`docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md` |

## 修订记录

| 版本 | 日期 | 修订人 | 修订说明 |
| --- | --- | --- | --- |
| V0.1 | 2026-12-16 | Python UDF JIT 项目组 | 首次提出：由环境变量控制的并查集运行时替换，接入现有启动引导。 |
| V0.2 | 2026-12-16 | Python UDF JIT 项目组 | 开关改为遵循 `UDFJIT_MODE`，仅在 `auto` 模式生效；补充全部原生表达式替换同时启用时的端到端结果。 |
| V0.3 | 2026-12-20 | Python UDF JIT 项目组 | 管线使用本地子进程传播（验收配置，`VOLC_DEDUP_NATIVE_PROPAGATION=1`）时也生效：另外替换 `runner.native_propagation.propagate_in_native_subprocess`；排序分组改为逐段排序；补充验收规模（1000 万行）的结果。 |

## Keywords 关键词

Python UDF JIT、启动引导、MinHash、LSH、去重、归组、并查集、标签传播、Daft、Ray、运行时替换。

## Abstract 摘要

按 `runner/minhash_lsh.py` 的结构实现的 Daft on Ray 去重管线，用“标签传播”把落进同一个桶的文档归成组。
这一步的数据很小，却要逐轮向 Ray 集群提交连接和分组任务，耗时占了整条管线的八成以上。
本文说明一个可选的运行时替换：设置 `UDFJIT_MINHASH_UNION_FIND=1` 后，现有启动引导在管线导入
`runner.minhash_lsh` 时，把其中的 `propagate_min_labels` 在内存里换成 Data-Juicer 风格的并查集。
分组结果和保留的文档与默认实现相同，管线仓库的文件不需要修改。

## List of abbreviations 缩略语清单

| 缩略语 | 英文全称 | 中文名 |
| --- | --- | --- |
| LSH | Locality-Sensitive Hashing | 局部敏感哈希 |
| UDF | User-Defined Function | 用户自定义函数 |

# 1 背景

MinHash 去重分四步：为每篇文档计算签名；把签名切成若干段，每段算出一个桶的编号；把落进同一个桶的文档归成组，
每组以编号最小的文档作为代表；只保留“自己就是代表”的文档。

管线用 `runner/minhash_lsh.py` 中的 `propagate_min_labels` 完成第三步。它在 Ray 集群上按轮执行：每一轮提交几次
连接和分组，直到某一轮没有文档改变所属的组。桶表只有“文档数 × 段数”行整数，10 万篇文档时约 80 万行、19 MB，
集群协作的开销远大于计算本身。在 204 上用 `cross_arch` 的 42 核适配版运行 10 万行数据，这一步平均耗时 326.3 秒，
占整条管线 398.9 秒的 82%；分区越多它越慢，168 核时约 59 分钟。

# 2 Data-Juicer 的做法

Data-Juicer 1.5.2 的去重算子 `DocumentMinhashDeduplicator`（`data_juicer/ops/deduplicator/document_minhash_deduplicator.py`）
同样先算签名、再分桶，归组时使用并查集（`UnionFind`，定义在 `data_juicer/ops/common/helper_func.py`）：

1. 逐个检查每个桶。桶里只有一篇文档时跳过。
2. 桶里有多篇文档时，取其中编号最小的一篇，把桶里的每一篇文档与它并入同一组。
3. 每次合并都让编号较小的根作为组长，所以一组的组长就是这组里编号最小的文档。
4. 一篇文档的组长就是它自己时，这篇文档被保留。

并查集在内存里一次处理完所有桶，不涉及集群协作。它得到的分组和代表与标签传播相同：两者都是把“同桶”关系
传递到闭包，再取每组最小的文档编号。

# 3 总体方案

| 改动 | 文件 | 作用 |
| --- | --- | --- |
| 并查集实现 | `src/python_udf_jit/integration/daft_ray/minhash_union_find.py` | 提供 `propagate_min_labels_union_find`，输入输出与被替换的函数相同 |
| 接入启动引导 | `src/python_udf_jit/bootstrap.py` | `UDFJIT_MINHASH_UNION_FIND=1` 时，为 `runner.minhash_lsh` 登记导入后钩子 |
| 本地传播入口的替换 | 同上两个文件 | 同一开关下，另外为 `runner.native_propagation` 登记导入后钩子，替换 `propagate_in_native_subprocess`（见第 3.1 节） |

启动引导文件 `docker/scalar-piercing/python-udf-jit-bootstrap.pth` 只有一行，调用 `bootstrap_from_environment()`。
镜像里安装的 `python-udf-jit-bootstrap.pth` 与它内容相同。本设计不新增启动文件，只扩展这个函数：
它仍然返回 Daft 钩子（`off` 模式下为空），并在 `auto` 模式且设置了开关时另外登记 MinHash 钩子。

钩子的工作方式与捕获层挂钩 Daft 的方式相同：`runner.minhash_lsh` 被导入并初始化完成后，钩子把模块里的
`propagate_min_labels` 指向新函数。`minhash_lsh_dedup` 在调用时按名字查找这个函数，因此会调用到新实现。
管线仓库的文件没有任何改动。

## 3.1 本地子进程传播的入口

验收配置设置了 `VOLC_DEDUP_NATIVE_PROPAGATION=1`。这时 `minhash_lsh_dedup` 不调用 `propagate_min_labels`，
而是调用 `runner/native_propagation.py` 中的 `propagate_in_native_subprocess(buckets, labels, id_col, *, num_docs)`：
把两张表写成文件，在一个关闭了捕获层的子进程里用同一个标签传播算法计算，再把结果读回来。
2026-12-20 起，同一个开关另外为 `runner.native_propagation` 登记导入后钩子，把这个函数换成
`propagate_in_native_union_find`。它的参数和返回值与原函数相同，直接在管线进程里调用
`propagate_min_labels_union_find`，不写文件，也不启动子进程。

同一版本还把排序分组改为逐段排序：原来对桶表的全部行按（段号，桶编号）做一次字典序排序，
现在对每一段分别排序。两种排序下每个桶包含的文档相同，结果不变；行数很多时逐段排序更快。

## 3.2 接口与命名

| 对象 | 名称 | 说明 |
| --- | --- | --- |
| 环境变量 | `UDFJIT_MINHASH_UNION_FIND` | 值为 `1` 时生效；命名沿用现有的 `UDFJIT_` 前缀 |
| 目标模块 | `runner.minhash_lsh` | 管线仓库中实现 MinHash 去重的模块 |
| 目标函数 | `propagate_min_labels` | 被替换的归组函数 |
| 替换函数 | `propagate_min_labels_union_find` | 位于 `python_udf_jit.integration.daft_ray.minhash_union_find` |
| 安装函数 | `install_union_find_propagation(module)` | 目标模块没有这个函数时不做改动，返回 `False` |
| 引导入口 | `install_minhash_union_find_hook()` | 位于 `python_udf_jit.bootstrap` |
| 本地传播的目标模块 | `runner.native_propagation` | 管线仓库中本地子进程传播的实现 |
| 本地传播的目标函数 | `propagate_in_native_subprocess` | 被替换的本地传播入口 |
| 本地传播的替换函数 | `propagate_in_native_union_find` | 位于同一个模块 |
| 本地传播的安装函数 | `install_union_find_native_propagation(module)` | 目标模块没有这个函数时不做改动，返回 `False` |
| 本地传播的引导入口 | `install_minhash_union_find_native_hook()` | 位于 `python_udf_jit.bootstrap`，与原有钩子共用开关 |
| 统计字段 | `union_find_` 开头 | 文档数、桶记录数、合并的桶数、各阶段耗时，写入去重步骤的统计 |

# 5 语义与约定

## 5.1 输入输出

`propagate_min_labels_union_find(buckets, labels, id_col, *, num_docs)` 返回 `(labels, stats)`。
`buckets` 的列为 `id_col`、`band_idx`、`band_hash`；返回的 `labels` 的列为 `id_col` 和 `component_rep`。
`stats` 保留 `propagation_rounds`、`propagation_changed_per_round`、`propagation_backend` 三个字段，
并加入 `union_find_` 开头的字段。

## 5.2 结果等价

每篇文档的代表是“与它直接或间接共享同一个桶的所有文档中编号最小的一篇”，与标签传播的结果一致。
单元测试用随机生成的桶表，把并查集的结果与一份独立的标签传播参考实现逐篇比较。

## 5.3 与模式和其他开关的关系

- 开关遵循 `UDFJIT_MODE`，只在 `auto` 模式生效；`off` 和 `observe` 模式下设置同样不起作用，这与其他执行层面的改动一致。
  不设置开关时不登记任何钩子，也不会导入 Daft 或 NumPy。
- 管线的两种传播配置都被覆盖：不设置 `VOLC_DEDUP_NATIVE_PROPAGATION` 时，管线调用被替换的 `propagate_min_labels`；
  设置为 `1` 时，管线调用被替换的 `propagate_in_native_subprocess`。两种情况下并查集都在管线进程里执行。
- 桶表缺少约定的列时，替换函数报错并指出缺少的列名，不回退到默认实现。

## 5.4 结果文件中的标记

管线代码在调用 `propagate_min_labels` 之后，会把统计里的 `propagation_backend` 固定写成 `current_runner`。
因此不启用本地传播时，结果文件中这个字段不能用来判断是否使用了并查集，应以 `union_find_` 开头的字段为准。
修正这个字段需要修改管线代码，不在本设计范围内。启用本地传播时，管线保留替换函数返回的统计，
`propagation_backend` 的值是 `union_find`，`propagation_rounds` 是 1。

# 6 验证

## 6.1 单元测试

`tests/unit/integration/daft_ray/test_minhash_union_find.py` 共 13 个测试，在 204 的容器里（Daft 0.7.2）全部通过：

- 归组：经过多个桶相连的文档得到同一个代表；只有一篇文档的桶不合并；文档编号不连续、行序打乱时代表仍是编号最小者；
  与参考的标签传播在随机桶表上逐篇一致；桶表缺少列时报错；本地传播入口返回的标签与参考实现一致；
  逐段排序与字典序排序分出的桶相同。
- 安装：只替换目标函数，模块的其他内容不变；模块没有目标函数时不做改动；本地传播入口同样如此。
- 启动引导：不设置开关时不登记钩子；设置开关时在 `off` 和 `observe` 模式下不登记，在 `auto` 模式下登记，
  并且不导入 Daft、NumPy 或 Ray；管线模块被导入后，函数恰好被替换一次；本地传播入口在同一个开关下登记自己的钩子。

同一目录下原有的测试全部通过；`test_language_helper` 的收集错误在基线中已经存在。

## 6.2 验收规模（1000 万行，本地传播配置）

2026-12-20 在 204 上按验收配置运行（`cross_arch` 档，168 核，168 个分区，带调优参数），设置
`UDFJIT_MINHASH_UNION_FIND=1`。并查集的统计为：文档 9991375 篇，桶记录 79931000 行，需要合并的桶 3452175 个。
传播一步的耗时从管线本地子进程的 108.9 到 116.9 秒降到 51.5 秒。完整结果和交替对比见
`docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md` 第 6.3 节。

## 6.3 10 万行、42 核适配版（不启用本地传播）

统一入口、`cross_arch` 的 42 核适配版、10 万行数据。

- 优化前：关闭捕获层（`UDFJIT_MODE=off`），运行 2 次。
- 优化后：`UDFJIT_MODE=auto`、`UDFJIT_COLUMNAR=1`、四个实验性替换开关（`UDFJIT_FINEWEB_LINKS_LOWERING`、
  `UDFJIT_FINEWEB_COPYRIGHT_LOWERING`、`UDFJIT_JOIN_TRANSLATE_LOWERING`、`UDFJIT_FINEWEB_LANGUAGE_ID_LOWERING`）
  和 `UDFJIT_MINHASH_UNION_FIND` 都设为 `1`，运行 3 次。

下表是各次的平均值。

| 配置 | 总耗时 | 清洗和过滤 | MinHash 全部三步 | 其中归组 | 文本切分 + 写入 Lance |
| --- | --- | --- | --- | --- | --- |
| 优化前 | 406.1 秒 | 60.5 秒 | 327.6 秒 | 325.7 秒 | 11.8 秒 |
| 优化后 | 77.0 秒 | 64.5 秒 | 2.6 秒 | 0.6 秒 | 4.1 秒 |

优化后整体快 5.3 倍，收益全部来自归组方式的改变。清洗和过滤没有变快（60.5 秒变成 64.5 秒），与
`2026-12-15-legacy-batch-udf-native-expression.md` 第 6.3 节的结论一致：批式执行下，原生表达式替换不缩短清洗链的耗时。

优化后生效的替换计划共 6 个：正则替换 3 个（去 HTML、去链接、去版权），字符替换 1 个（标点规范化），
`join_translate` 1 个（空白规范化），长度过滤 1 个。守卫检查 6 次，回退重建 0 次。执行计划第一个阶段里的 actor 池
mapper 阶段从 7 个减到 2 个，剩下的是去邮箱和 Unicode 修复。语言识别过滤的开关虽然打开，但这一步没有被替换
（对应的计划计数为 0）。

五次运行的输出相同：按文档编号排序后计算内容摘要，优化前 2 次和优化后 3 次的摘要一致，都是 99879 行。
并查集本身的统计为：文档 99910 篇，桶记录 799280 行，需要合并的桶 156 个，编号发生变化的文档 31 篇。

作为对照，管线自带的本地归组开关（`VOLC_DEDUP_NATIVE_PROPAGATION=1`）此前单独测过一次：归组 1.2 秒，总耗时 74.6 秒，
输出与默认做法相同。

验收基线的启动方式带有这项调优参数（`baselines/v1/cases/kunpeng950/BM-TXT-02.md` 第 5 节）。按验收基线的调优参数
（线程数按 42 核适配）在 204 上补测 10 万行数据：不启用任何加速时总耗时 58.5 秒，其中归组 1.1 秒（1 次）；
当时的三项加速全部启用时总耗时 50.7 秒（3 次），归组仍是 1.1 秒，输出相同。那时的替换在本地传播配置下不被调用，
收益来自清洗和过滤一段的改进。2026-12-20 之后，替换在本地传播配置下也生效（第 3.1 节），结果见第 6.2 节。

# 7 局限

1. 替换依赖管线模块 `runner/minhash_lsh` 和 `runner.native_propagation` 的函数名，以及桶表的列名。
   管线改变这些约定时，替换会报错而不是静默失效。
2. 归组时整张桶表要读进管线进程的内存，大小随“文档数 × 段数”增长。1000 万篇文档、7993 万行时约 1.9 GB。
3. 端到端测量只在 204 上进行：10 万行、42 核适配版，以及 1000 万行、168 核的验收配置；没有在其他机器上测量。
4. 改动未经 python-udf-jit 维护者审查。

# 8 依据

- 代码：python-udf-jit 分支 `feat/batch-udf-native-expression-and-minhash-union-find`；`src/python_udf_jit/bootstrap.py`、
  `src/python_udf_jit/integration/daft_ray/minhash_union_find.py`。
- 管线：volc_operator_sim 提交 `8bd1ac5fe410`，`runner/minhash_lsh.py`、`runner/native_propagation.py`。
- Data-Juicer：版本 1.5.2，`data_juicer/ops/deduplicator/document_minhash_deduplicator.py`、`data_juicer/ops/common/helper_func.py`。
- 需求与实验记录：Multica DON-103。
