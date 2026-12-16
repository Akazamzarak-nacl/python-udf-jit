# Python UDF JIT 旧式批式 UDF 的原生表达式降级与登记丢弃设计说明

## 产品版本&密级

| 项目 | 内容 |
| --- | --- |
| 产品/组件 | Python UDF JIT / Daft + Ray 适配层（`src/python_udf_jit/integration/daft_ray/`） |
| 设计范围 | 旧式批式 UDF（`@daft.udf`）的原生表达式降级；原生计划执行成功后的登记丢弃 |
| 目标版本 | 基线提交 `7055182a29c` 之上，Daft 0.7.2 / Python 3.14 / Ray |
| 密级 | 内部 |

## 拟制信息

| 项目 | 内容 |
| --- | --- |
| 状态 (Status) | Implemented；未经 python-udf-jit 维护者审查 |
| 作者 (Authors) | Python UDF JIT 项目组 |
| 创建日期 (Created) | 2026-12-15 |
| 相关 Issue | Multica DON-103（接续 DON-102） |
| 上游设计 | `docs/design/2026-07-29-python-udf-jit-scalar-mainline-function-design.md`（功能项一：透明接入） |

## 修订记录

| 版本 | 日期 | 修订人 | 修订说明 |
| --- | --- | --- | --- |
| V0.1 | 2026-12-15 | Python UDF JIT 项目组 | 首次提出：识别按元素处理的批式包装、挂钩旧式 `UDF.__call__`、原生计划执行成功后丢弃登记。 |

## Keywords 关键词

Python UDF、Daft、批式 UDF、`@daft.udf`、原生表达式、降级、登记（lineage）、强制回退、`union_all`、`collect()`。

## Abstract 摘要

捕获层此前只会把**逐行** UDF（`@daft.func`，经 `Func.__call__` 构造表达式）替换成语义等价的 Daft 原生表达式。
正式基线从统一入口启动时，mapper 以**批式** UDF（`@daft.udf`，经 `UDF.__call__` 构造表达式）运行，
这条入口没有被挂钩，所以清洗步骤在正式运行方式下从来没有被替换过。

本文说明三处改动：

1. 识别一种“逐个元素原样处理”的批式包装函数，并找到它包裹的那个单行函数；
2. 给旧式入口 `UDF.__call__` 装上同样的钩子，使这种批式 UDF 被替换成与逐行形态相同的原生表达式；
3. 带守卫的原生计划执行成功、Daft 把结果缓存在 DataFrame 对象上之后，丢弃这个对象上的登记，
   避免后续 `union_all` / `join` / `groupby` 触发强制回退、把整条清洗链重跑一遍。

## List of abbreviations 缩略语清单

| 缩略语 | 英文全称 | 中文名 |
| --- | --- | --- |
| AST | Abstract Syntax Tree | 抽象语法树 |
| UDF | User-Defined Function | 用户自定义函数 |
| LSH | Locality-Sensitive Hashing | 局部敏感哈希 |

## 前言

DON-102 分析了 FineWeb 文本管线（`tasks/pipeline_text_fineweb_minhash_lsh_v1.json`，14 步）在打开捕获层后反而变慢的原因：
清洗链的 UDF 被替换成了原生表达式，但 MinHash 去重内部的 `union_all` 和 `join` 属于“强制回退”方法，
它们不看守卫结果，直接按原 Python UDF 重新生成计划，于是清洗链被重复执行。
成员随后提出两点要求：让替换在正式的批式运行方式下也生效；采用讲解文档最后建议的“执行成功后清除登记”的办法。
本文记录这两点的实现、验证结果和局限。

# 1 背景与问题

## 1.1 两条入口

| 运行方式 | mapper 的形式 | 表达式在哪里构造 | 改动前是否被替换 |
| --- | --- | --- | --- |
| 直接运行 `runner/run_perf_suite.py` | 逐行 UDF（`@daft.func`） | `Func.__call__` | 是 |
| 统一入口 `scripts/pipelines/run_primary_pipeline.py` | 批式 UDF（`@daft.udf`，actor 池） | `UDF.__call__` | 否 |

捕获层只挂钩了 `Func.__call__`。Daft 0.7.2 的 `@daft.udf` 返回的是一个 `UDF` 数据类对象，
它的 `__call__` 直接构造 `Expression.udf(...)`，不经过 `Func.__call__`，所以批式 mapper 以前从未被替换。

## 1.2 批式 mapper 的真实形状

管线仓库 `runner/pipeline_builder.py` 把每个单行函数包成批式 UDF，源码如下：

```python
@daft.udf(return_dtype=return_dtype, use_process=True, ...)
def process_batch_udf(s):
    vals = s.to_pylist() if hasattr(s, "to_pylist") else list(s)
    if not vals:
        return []
    return [fn(v) if v is not None else None for v in vals]
```

它对每个元素只做一件事：原样交给单行函数 `fn`；空值（`None`）不交给 `fn`，直接原样返回。
也就是说，这个批式 UDF 的逐元素语义与“逐行 UDF 包着 `fn`”完全相同。

## 1.3 强制回退带来的重跑

捕获层替换成功时，会在 DataFrame 对象上登记三样东西：原来的 UDF 表达式、换成的原生表达式、替换时成立的条件（守卫）。
Daft 的一组方法（`union_all`、`join`、`groupby`、`concat` 等）被列为“强制回退”方法：
调用它们时，只要操作数带有登记，就不复查守卫，直接按原 Python UDF 重新生成一份 DataFrame 副本再去执行。
MinHash 去重内部先用 `collect()` 把清洗结果算出来，然后做 `union_all` 和 `join`。
`collect()` 之后结果已经缓存在那个 DataFrame 对象上，但登记还在，于是后面的 `union_all` / `join` 仍然回退，
生成没有缓存结果的新副本，把整条清洗链重新执行。在 168 个分区的配置下，回退重建时 UDF actor 启动超时，表现为卡死。

# 2 总体方案

| 改动 | 文件 | 作用 |
| --- | --- | --- |
| 一 | `typed_loop_worker.py` | 识别“逐个元素原样处理”的批式包装，解析出它包裹的单行函数 |
| 二 | `control.py` | 挂钩旧式 `UDF.__call__`；满足条件时返回带回退的 UDF 表达式并绑定原生表达式 |
| 三 | `control.py`、`native_expression.py` | 终端方法执行成功且结果已缓存时，丢弃该 DataFrame 对象上的登记 |

# 3 改动一：识别按元素处理的批式包装

## 3.1 识别的包装形状

`_unwrap_batch_elementwise` 只认一种源码形状，共三条语句：

```python
def batch(series):                                             # 恰好一个位置参数
    values = series.to_pylist() if hasattr(series, "to_pylist") else list(series)
    if not values:
        return []
    return [callee(item) if item is not None else None for item in values]
```

## 3.2 识别规则

通过 AST 逐项核对，任何一项不满足就不识别（返回“不是这种包装”）：

1. 函数恰好有一个位置参数，没有仅限关键字参数、`*args`、`**kwargs`；去掉文档字符串后恰好三条语句。
2. 第一条语句是赋值，右边是条件表达式：`<入参>.to_pylist()`，条件是 `hasattr(<入参>, "to_pylist")`，否则 `list(<入参>)`。两个分支都不带额外参数。
3. 第二条语句是 `if not values: return []`，没有 `else` 分支，返回的是空列表。
4. 第三条语句是 `return`，返回一个单层列表推导式：迭代变量来自 `values`，没有过滤条件；
   每个元素写成 `callee(item) if item is not None else None`，`callee` 是一个名字，调用时只传 `item` 一个位置参数、不传关键字参数。
5. `callee` 是函数闭包里能解析到的一个 Python 函数（不是内建函数、不是可调用对象），并且它的名字不与入参、`values`、迭代变量重名。

识别成功后，解析结果里的 `batch_elementwise` 标记为真，`function` 指向 `callee`。

## 3.3 嵌套批式包装被拒绝

`resolve_typed_loop_callable` 逐层剥包装。批式包装只允许出现在最外层；如果剥掉一层后又遇到一个批式包装，
抛出 `nested_batch_wrapper_unsupported`，整个捕获失败、保留原 UDF。这样可以保证“每个元素恰好经过一次 `callee`”，
不会出现两层批式包装交错、语义无法证明的情况。

# 4 改动二：挂钩旧式 UDF 入口

## 4.1 入口条件

`install_daft_control_hooks` 在挂钩 `Func.__call__` 的同时，挂钩 `UDF.__call__`（通过 `daft.udf` 的全局命名空间找到 `UDF` 类）。
钩子只在以下条件全部满足时尝试替换，否则原样调用原方法：

| 条件 | 说明 |
| --- | --- |
| `UDFJIT_COLUMNAR` 为 `1` 或 `native-expr` | 与逐行路径的开关一致 |
| 调用参数恰好是一个表达式，没有关键字参数 | 只处理单列 mapper |
| `inner` 是普通 Python 函数 | 类形式的 UDF 不处理 |
| `init_args`、`batch_size` 为空 | 带初始化参数或分批大小的 UDF 不处理 |
| `resource_request` 不要求 GPU，且 `num_cpus` 不超过 1 | 资源请求特殊的 UDF 不处理 |
| 包装被识别为按元素处理（第 3 节） | 否则不处理 |
| 返回类型是 `string` 或 `bool` | `string` 走字符串变换捕获，`bool` 走长度谓词或语言判定谓词捕获 |
| 捕获到的计划通过了实验开关 | 与逐行路径使用同一个 `_fineweb_experimental_plan_enabled` |

## 4.2 替换结果

满足条件时，钩子先用原方法构造原来的 UDF 表达式（作为回退），再把这个表达式与原生表达式绑定，
登记为“候选”，计数器加一，最后返回回退表达式。之后 `where` / `select` / `with_columns` 等方法与终端方法
按逐行路径相同的逻辑处理这份候选：终端方法执行前检查守卫，守卫成立就用原生计划，否则用回退表达式。

## 4.3 空值直通，不加空值守卫

逐行路径上，单行函数对空值的行为需要另行证明，证明不了时捕获层会附加一个“空值守卫 UDF”，
在执行时确认输入没有空值。批式包装的源码已经写明：元素为 `None` 时不调用单行函数，直接返回 `None`；
而 Daft 的标量表达式对空输入返回空。因此这条路径上原生表达式的空值行为与原 UDF 一致，不需要附加空值守卫。

## 4.4 卸载

`uninstall_daft_control_hooks` 同时恢复 `UDF.__call__`。安装状态检查也把它计算在内：
只装了一部分钩子时返回 `partial_hook_state`，不会带着残缺的状态继续运行。

# 5 改动三：执行成功后丢弃登记

## 5.1 做法

终端方法（`collect`、`to_pandas`、`write_*` 等）的钩子在调用原方法之后，检查两件事：
本次没有发生回退重建，并且这个 DataFrame 对象上已经有了缓存结果（Daft 把 `collect()` 的结果保存在对象自身的 `_result` 属性上）。
两件事都成立时，调用 `NativeExpressionLineageRegistry.forget(self)` 丢弃这个对象上的登记。

## 5.2 丢弃的理由

登记的作用是：在计划真正执行之前，保留“换回 Python UDF”的能力。原生计划已经带着守卫执行过一次并且成功，
结果已经算好并缓存，这份能力在这个对象上不再有用。保留它只有一个后果：后面由这个对象派生的 DataFrame
在 `union_all` / `join` / `groupby` 时触发强制回退，重新生成没有缓存结果的副本，把已经算过的清洗链再跑一遍。

## 5.3 不丢弃的情况

| 情况 | 处理 | 原因 |
| --- | --- | --- |
| 终端方法执行时守卫未通过，发生了回退重建 | 不丢弃 | 对象上没有缓存结果，后续使用仍需回退 |
| 终端方法是 `write_*` | 不丢弃 | 写出操作不在对象上缓存结果 |
| 对象上还没有缓存结果 | 不丢弃 | 计划可能尚未执行 |

丢弃只针对这一个对象。在它执行之前由它派生出去的其他 DataFrame 对象各自持有登记，不受影响。

# 6 验证

## 6.1 单元测试

在 204 的容器里（镜像 `python-udf-jit-volc:u13-stock-ft`，Daft 0.7.2，Python 3.14.3）运行
`tests/unit/integration/daft_ray/` 下的三个文件：

| 文件 | 结果 |
| --- | --- |
| `test_legacy_batch_native_expression.py`（新增，8 个） | 全部通过 |
| `test_typed_loop_worker_batch.py`（新增，10 个） | 全部通过 |
| `test_control_hook.py`（原有，56 个） | 56 个通过；另有 1 个收集阶段错误 `test_language_helper` |

`test_language_helper` 是基线 `7055182a29c` 就存在的问题：一个辅助函数以 `test_` 开头且带参数，被 pytest 当成测试收集，
报 `fixture 'value' not found`。本次改动没有触碰这个文件。

新增测试覆盖：包装识别（精确匹配、经由行式薄包装、带额外逻辑 / 丢弃空值 / 重排序 / 非函数被调用方时不识别、嵌套批式包装拒绝）、
批式 UDF 被替换为原生表达式、空值原样保留、逐行路径仍然附加空值守卫而批式路径不附加、
执行成功后不再重建登记、卸载后恢复旧式入口。没有安装 Daft 时测试跳过。

## 6.2 统一入口加 `cross_arch` 档：替换是否生效

管线为 `tasks/pipeline_text_fineweb_minhash_lsh_v1.json`，数据为 FineWeb-Edu 前 10 万行。
204 的内存远小于正式档的要求，所以使用适配版配置；正式档的原始数值没有在 204 上跑过。

| 配置 | 说明 |
| --- | --- |
| 168 核适配版 | 只把 `total_gb` / `object_store_gb` 从 1344 / 600 改为 300 / 100，其余与正式档相同 |
| 42 核适配版 | 在 168 核适配版基础上，再把 `ray_cpus` / `ad_partitions` / `udf_actors_total` 从 168 改为 42，`total_gb` / `object_store_gb` 改为 100 / 32 |

**168 核适配版（`UDFJIT_COLUMNAR=native-expr`，运行 9 分钟后主动停止）**：清洗链在 3 分钟内跑完，随后进入 MinHash 去重并越过了
`union_all` 与第一轮 `join`。计数器：替换计划 3 个（`length`、`regex`、`translation` 各 1），守卫检查 3 次，回退重建 0 次，
没有出现“UDF actor 启动超时”，没有 worker 死亡。整条管线在这个配置下无法在 204 上跑完：
关闭捕获层的对照臂在同一位置（MinHash 末段的原生阶段）触发宿主机全局 OOM（`dmesg` 记录单个 Ray worker 的匿名内存达到 79 GB），
204 宿主机总内存 753 GB，其中约 650 GB 被其他任务占用。这与捕获层无关。

**42 核适配版（完整运行）**：关闭捕获层时执行计划里有 7 个 actor 池的批式 mapper 阶段；打开后剩下 5 个，
去 HTML 变成 `regexp_replace`，标点规范化变成一串 `replace`，长度过滤变成 `length` 加一个空值守卫 UDF。
计数器与 168 核一致：替换计划 3 个，守卫检查 3 次，回退重建 0 次。

统一入口下只有 3 个清洗步骤被替换，而不是逐行形态下的 4 个：任务文件设置了 `official_text_ops: true`，
空白规范化改用 `ops/datajuicer_official_text_ops.dj_official_whitespace_normalization`（先去掉首尾空白，再把一组空白字符逐个换成空格）。
捕获层能把它识别为 `join_translate` 计划，但这个计划默认关闭（`UDFJIT_JOIN_TRANSLATE_LOWERING=0`）。
之前“4 个替换计划”的结果都来自 `official_text_ops: false` 的形态，那里的空白规范化是另一种实现，被识别为默认开启的 `whitespace` 计划。

## 6.3 统一入口加 `cross_arch` 档：耗时与输出（42 核适配版，每一臂独立启动一次 Ray）

| 臂 | `UDFJIT_COLUMNAR` | 总耗时（秒） | 清洗链首次执行（秒） | 标签传播（秒） | 输出行数 |
| --- | --- | --- | --- | --- | --- |
| 关闭 | 0 | 400.6 | 54.3 | 327.2 | 99879 |
| 关闭（重跑） | 0 | 397.2 | 52.4 | 325.5 | 99879 |
| 打开 | `native-expr` | 412.6 | 63.5 | 329.9 | 99879 |
| 打开（重跑） | `native-expr` | 407.9 | 57.2 | 331.2 | 99879 |
| 打开 | `1` | 408.9 | 60.1 | 329.4 | 99879 |

六次运行（含 `native-expr` 加 `UDFJIT_JOIN_TRANSLATE_LOWERING=1` 的一次）写入 Lance 的输出逐行相同：
按 `source_doc_id` 排序后对全部列计算 SHA-256，六次的摘要相同（`295c352c…ad990`）。

**结论**：从统一入口进来，替换确实生效，运行不卡死，不回退重跑，输出一致。但批式执行规则下**没有提速**：
总耗时比关闭时多 2% 到 3%，清洗链本身多 5 到 9 秒（同一配置重跑一次，总耗时相差 3 秒，清洗链相差 2 到 6 秒）。
这与逐行形态的结果（整体 1.176 倍、清洗链 1.64 倍）方向相反，不满足“优化效果不小于之前”。

原因分析（其中 1、2 有数据支撑，3 是推断）：

1. 标签传播占总耗时的 82%（约 327 秒），它是 Daft 原生代码，替换对它没有影响；替换只能作用在占 13% 的清洗链上。
2. 批式执行规则下，每个 mapper 是一个带 actor 池的批式 UDF，42 个分区、每个池 5 个 actor 并行执行，清洗链的耗时主要不在被替换的那几步的 Python 计算上。
   之前直接运行 `run_perf_suite` 的批式形态实验（16 核）同样是持平的（清洗链 200.4 秒对 198.7 秒）。
3. 替换后的计划多出一个前置 `Project`、空值守卫 UDF 和守卫检查，在清洗链本身很短的情况下，这几秒的额外开销盖过了节省的时间。

## 6.4 与逐行形态的对照

| 形态 | 入口 | 清洗链：关闭 → 打开 | 整体：关闭 → 打开 |
| --- | --- | --- | --- |
| 逐行 UDF，4 核 | `runner/run_perf_suite.py` | 104.9 → 63.9 秒（1.64 倍） | 228.2 → 194.1 秒（1.176 倍） |
| 批式 UDF，16 核 | 直接运行，环境变量模拟批式 | 200.4 → 198.7 秒（持平） | 215.1 → 210.4 秒（持平） |
| 批式 UDF，42 核，`cross_arch` 42 核适配版 | 统一入口 | 53.4 → 60.4 秒（两次平均，慢 13%） | 398.9 → 410.3 秒（两次平均，慢 2.9%） |

逐行形态下的提升来自把逐行调用 Python 的开销换成 Daft 内部计算。正式运行方式下 mapper 已经按批并行执行，
这部分开销本来就小，替换带来的收益也随之消失。

## 6.5 已解决的问题

打开 `UDFJIT_JOIN_TRANSLATE_LOWERING=1` 的那一臂（42 核适配版）计数器与默认臂完全相同，执行计划里仍有 5 个 actor 池阶段，
即空白规范化没有被替换。原因已经查明并修复：诊断计数只接受五种计划，没有 `join_translate`。设置了诊断目录
`UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` 时，钩子在绑定原生表达式之后记录计划种类，这一步抛出异常，被钩子的兜底逻辑吞掉，
整个替换随之放弃；不设置诊断目录时则替换成功，所以之前计划导出和真实运行的结果不一致。
修复是在 `ColumnarRuntimeCounters` 中增加 `native_expression_join_translate_plans`，并新增回归测试
（`test_batch_passthrough_lowers_an_enabled_join_translate_plan`，在设置诊断目录的条件下运行）。

## 6.6 仍未解决的问题

- 168 分区的完整运行在 204 上因宿主机内存不足无法完成，所以没有 168 核适配版的总耗时数据。

# 7 局限与未覆盖

1. 只识别第 3.1 节这一种源码形状。包装函数的写法稍有不同（例如多一个参数、换一种判空写法）就不会被替换，捕获层保持原 UDF。
2. 只处理单列 mapper；多列 UDF、类形式 UDF、带初始化参数或分批大小的 UDF 不处理。
3. 替换范围与逐行路径相同：去链接、去邮箱、去版权、Unicode 修复等计划默认被实验开关关闭，仍然运行 Python。
4. 丢弃登记只发生在终端方法执行成功之后。如果回退发生在第一次执行之前（例如任务最后不写入 Lance，
   而是用强制回退名单里的方法读取结果），没有缓存结果可以依赖，本文的办法不起作用。
5. 改动只在 Daft 0.7.2 上验证过。`@daft.udf` 自 Daft 0.7.0 起已被标记为弃用，迁移到 `@daft.func` / `@daft.cls` 后不再需要改动二。
6. 改动未经 python-udf-jit 维护者审查。

# 8 依据

- 代码：python-udf-jit 提交 `7055182a29c`（基线）与本设计对应的提交；`src/python_udf_jit/integration/daft_ray/` 下的 `control.py`、`native_expression.py`、`typed_loop_worker.py`。
- 管线：volc_operator_sim 提交 `8bd1ac5fe410`，`runner/pipeline_builder.py` 第 103–108 行（批式包装），`runner/minhash_lsh.py` 第 141–142 行（`union_all` 后紧跟 `collect`）。
- 测试：`tests/unit/integration/daft_ray/test_legacy_batch_native_expression.py`、`test_typed_loop_worker_batch.py`。
- 需求与分析：Multica DON-102、DON-103。
