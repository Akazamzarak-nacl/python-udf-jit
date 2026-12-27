# ADS 视频处理计时窗口的解码与张量组装融合设计说明

## 产品版本&密级

| 项目 | 内容 |
| --- | --- |
| 产品/组件 | Python UDF JIT 启动引导（`src/python_udf_jit/bootstrap.py`）与 Daft 集成层（`src/python_udf_jit/integration/daft_ray/video_fused_window.py`） |
| 设计范围 | 在不修改管线仓库的前提下，把 ADS 视频 dataloader 一个计时窗口里的解码 UDF 和张量组装 UDF 放进同一个进程池执行，并去掉主进程取回张量时的一次整体拷贝 |
| 目标版本 | 分支 `feat/batch-udf-native-expression-and-minhash-union-find` 的 `1c29966` 之上，Daft 0.7.2 / Python 3.11.18 / Ray 2.48.0 / PyAV 17.1.0 / pylance 8.0.1 |
| 密级 | 内部 |

## 拟制信息

| 项目 | 内容 |
| --- | --- |
| 状态 (Status) | Implemented（B2 路线实测；引擎路线只做了源码分析与同一条代码路径的单元测试）；未经 python-udf-jit 维护者审查 |
| 作者 (Authors) | Python UDF JIT 项目组 |
| 创建日期 (Created) | 2026-12-27 |
| 相关 Issue | Multica DON-111 |
| 相关设计 | `docs/design/2026-12-21-least-loaded-actor-pool-dispatch.md`、`docs/design/2026-12-17-filter-actor-pool.md` |

## 修订记录

| 版本 | 日期 | 修订人 | 修订说明 |
| --- | --- | --- | --- |
| V0.1 | 2026-12-27 | Python UDF JIT 项目组 | 首次提出：解码与张量组装融合为一个 UDF，主进程分块取回张量。 |

## Keywords 关键词

Python UDF JIT、启动引导、ADS 视频、dataloader、Daft、Ray、actor pool、融合、combine_chunks、运行时替换。

## Abstract 摘要

ADS 视频 dataloader（`runner.ad_video_gop_dataloader`）的计时窗口由两个 `daft.cls` UDF 串联组成：解码 UDF 把每个目标帧的像素作为 Arrow 二进制列交回，Daft 用 `list_agg` 把它们按 batch 重新洗牌，再交给张量组装 UDF 缩放、填充成一个张量。两个 UDF 各有一个 `max_concurrency` 个 Ray actor 的进程池，管线为每个查询窗口重新创建两个池，所以一个窗口要先后付两次进程启动：第二个池要等第一个阶段产出数据后才能开始。典配基线（BM-AD-05）里解码段在第 25 秒结束，而最后一个组装 actor 到第 70.8 秒才完成启动，整个窗口的组装计算量按 168 个进程摊开只有几秒。像素还两次经过 Ray 对象存储；主进程取回时又对全部张量做一次 `combine_chunks` 整体拷贝。

本文说明一个可选的运行时替换：设置 `UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1` 后，启动引导在内存里替换管线模块的 `_run_window`。替换后的窗口用管线自己的函数构建同样的连接与读取计划，把每个 batch 的全部流分组聚成一行，交给一个 `daft.cls` UDF；在这个 UDF 内部，管线自己的解码 `Func` 和 `TensorAssembler` `Func` 通过 Daft 的即时批绑定先后执行，像素不再跨进程。进程池就是解码 UDF 原来的池，所以一个窗口只付一次进程启动。主进程按 Arrow 块逐块取只读视图，不再整体拷贝。结果表的列与管线原来的窗口一致，主进程继续按原来的方式计算哈希、统计与读取计划。

在 204 上用 B2 路线（开源 Lance + PyAV）实测：296 个 batch、5328 个目标帧的窗口，三种配置交替各运行 3 次，基线平均 40.3 秒，只开分块取回平均 36.7 秒，融合后平均 21.7 秒（1.85 倍）；592 个 batch 的规模各运行 1 次，基线 89.1 秒，融合后 29.1 秒（3.06 倍）。每次运行管线自带的检查全部通过，目标帧的 sha256 与基线逐个一致。引擎路线没有在 204 上运行（缺少媒体引擎构建产物），只做了源码分析。

## 1. 背景与问题

验收只给两个视频处理阶段计时：引擎路线与 B1 路线（BM-AD-05，鲲鹏 950，168 核）。典配基线里一个窗口平均 105.4 秒（引擎路线），时间线是：

| 段 | 起止（秒） | 说明 |
| --- | --- | --- |
| 解码 | 6.3～25.1 | 145 个进程，538 次调用，754 核秒 |
| 解码结束到组装开始 | 9.1 | `list_agg` 聚合与重新分区 |
| 张量组装 | 34.3～79.2 | 144 个进程，467 次调用，384 核秒；最后一个组装进程到 70.8 秒才完成启动 |
| 组装结束到窗口结束 | 26.2 | 张量整体取回主进程与查询收尾 |

组装段 384 核秒的计算量按 168 个进程摊开只有约 2.3 秒，却持续了 45 秒，说明这一段由进程启动决定而不是由计算决定。168 核的预算平均只用了两成。

2026-12-27 在 204 上用 B2 路线（唯一能在 204 上端到端运行的路线）复现了同样的时间形状。配置是 64 个 Ray 处理器、32 个分区、`udf-concurrency 64`、`udf-batch-size 4`、worker 张量模式（`1280x704`）、592 个 batch（10656 个目标帧，把 s0 档的 37 个 `r1` batch 复制 16 份）放在一个窗口里：

| 段 | 起止（秒） | 说明 |
| --- | --- | --- |
| 解码与计划 | 0～33.7 | 到第一个组装 actor 开始初始化 |
| 张量组装 | 33.7～73.3 | 58 个进程，190 次调用，249 核秒的调用时间；actor 到 64.2 秒才全部启动 |
| 取回与收尾 | 73.3～89.1 | 主进程 `combine_chunks` 拷贝 28.8 GB（`driver_arrow_view_s` 12.2 秒） |

窗口墙钟 89.1 秒，窗口内平均忙核 26.3（占 64 核的 41%）。

问题的三个来源：

1. **两次进程池启动。** 解码 UDF 和组装 UDF 各建一个池，且组装池要等 `list_agg` 把解码结果按 batch 洗牌之后才有输入；两次启动前后相接。
2. **像素两次经过对象存储。** 解码 UDF 交回的每个目标帧 2.7 MB 的像素（18 个目标共 48.7 MB）先进入 Ray 对象存储，被聚合任务读入进程内存（204 上一次运行里这个聚合进程持有 71 GB），再交给组装 UDF。
3. **主进程的一次整体拷贝。** 管线在主进程对返回的张量列调用 `combine_chunks()`，把窗口里全部张量（592 个 batch 共 28.8 GB）再拷贝一遍，之后才取视图。

## 2. 管线一个计时窗口的执行路径

以下按 `volc_operator_sim` 的 `04fd61e`（`master`）叙述，行号以该提交为准。

1. **连接（F）。** `_resolved_df`（`runner/ad_video_gop_dataloader.py:548`）用 `daft.from_pylist` 把内存中的冻结请求清单变成 DataFrame，与 `read_lance(frames_uri)` 选出的帧索引列做左连接，缺失的目标按历史位置记 `missing_history` / `missing_camera`。
2. **读取计划（G）。** `_gop_plan`（`:572`）按 (batch_id, stream_id, gop_id) 去重，并用窗口函数把首尾相接的 GOP 合并成读取区间。B2 路线用它；引擎路线把读取规划交给引擎，不做 G。
3. **解码 UDF（H）。** 三条路线的差别只在这里：
   - 引擎路线 `_e_query`（`:1535`）按 batch_id 聚合成一行（18 个目标），`_make_e`（`:1436`）的 `EngineDecoder.__call__` 调用 Lance 媒体引擎的 `read_frames_batch`，一次调用返回整批。
   - B1 路线 `_b1c_query`（`runner/ad_video_b1_container.py:278`）按 (batch_id, stream_id) 聚合成一行，`_make_b1c`（`:209`）调用同事 `official.py` 的 `read_frames_batch_b1`（按文件 sha256 校验后加载）。
   - B2 路线 `_b2_query`（`:822`）同样按 (batch_id, stream_id) 一行，把该组的全部读取区间、唯一 GOP 与目标打包在同一行，`_make_b2`（`:749`）用 PyAV 解码，每个唯一 GOP 只解一次。
   三条路线都用 `daft.cls(**_cls_kwargs(cfg))`（`:202`）：`udf_concurrency > 1` 时传 `max_concurrency`，Ray 下就是一个 `max_concurrency` 个 Ray actor 的进程池，每次调用最多 `udf_batch_size` 行。
4. **聚合与张量组装 UDF（I 的 worker 模式）。** `_run_worker_tensor_window`（`:1110`）把解码输出 `list_agg` 成每个 batch 一行，`into_partitions(cfg.partitions)` 重新分区，再交给 `_make_tensor_stage`（`:1043`）的 `TensorAssembler`：`assemble_resized`（`:1001`）对每个目标做 libswscale 缩放（threads=1）并写进 `[history, camera, H, W, 3]` 的张量，最后 `tobytes()` 成一个 Arrow 二进制。
5. **取回。** `to_arrow()` 把整个窗口的结果取回主进程，主进程在 `_run_worker_tensor_window` 里对 `t` 列 `combine_chunks()`（`:1126`），再取零拷贝视图。
6. **停表之后。** `_result_rows`（`:1201`）从交付张量的切片重算每个目标的 `rgb_sha256`，与独立 oracle 比对；`_write_lance`（`:1554`）落盘。这些不在计时范围内。

两条计时路线（引擎与 B1）共用第 1、4、5、6 步，只在第 3 步不同。

## 3. 设计

### 3.1 融合 UDF

设置 `UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1` 后，启动引导在 `runner.ad_video_gop_dataloader` 导入完成时调用 `install_video_window`，把模块的 `_run_window` 换成一个分派函数。分派函数在确认适用后，构建融合计划并运行：

- **B2 路线。** 用管线自己的 `_resolved_df`、`_gop_plan`、`_target_struct` 重建 `_b2_query` 的连接、读取计划和三个分组（代码与 `_b2_query` 的前半部分相同），然后按 batch_id 再聚合一次：每个 batch 的全部流分组放进一个 `udfjit_plans` 列（每个流分组是一个含 `group_stream`、`targets`、`ranges`、`gops` 的结构体），`group_streams` 与 `ranges_l` 随行带回，供停表后的读取计划对账。不再做第二次 `into_partitions`。
- **引擎路线。** 用管线自己的函数重建 `_e_query` 的分组（每个 batch 一行，`targets` 列），直接交给融合 UDF。
- **融合 UDF**（`make_fused_udf`）是一个 `daft.cls` 类，它的 `daft.cls` 参数取自管线自己的 `_cls_kwargs(cfg)`，所以进程池与解码 UDF 原来的池完全一样。它的批方法对每一行（一个 batch）做两件事：按解码 UDF 自己的 `batch_size` 把该 batch 的流分组切成几段，逐段调用解码批方法；再把该 batch 的全部解码输出作为一个列表交给组装批方法。

两次调用都走 Daft 0.7.2 的即时批绑定：`daft.cls` 返回的包装对象在没有 Expression 参数时调用 `Func.__call__`，`Func.__call__` 用 `ClsBase._daft_bind_method` 把方法绑定到本进程的类实例上执行（`daft/udf/udf_v2.py:219-231`）。因此在融合 actor 里：

- 解码批方法仍然是管线自己的 `B2Decoder.__call__` / `EngineDecoder.__call__`，读取相同的字节区间、解码相同的 GOP，`read_calls`、`decoded_gops`、`decoded_frames` 等计数与原来相同，管线的 `b2_gop_reuse`、`b2_decode_minimal` 检查照常通过。
- 组装批方法仍然是管线自己的 `TensorAssembler.__call__`，收到的解码输出列表与 `list_agg` 之后得到的相同，缩放、填充、`rgb_sha256` 与 `decode_stats` 都由它计算。
- 解码输出的像素（`rgb` 二进制）从未离开进程，不再进入 Ray 对象存储。

融合 UDF 的返回类型与 `TensorAssembler` 的相同，所以结果表的 `t` 列与管线原来的窗口一致。

### 3.2 主进程分块取回

管线原来的窗口在主进程对 `t` 列调用 `combine_chunks()`，这会把窗口里全部张量的二进制数据合并到一个新缓冲区。`collect_window` 改为逐个 Arrow 块调用管线的 `_struct_columns` 与 `_binary_views`，把视图、形状、布局、有效掩码、元数据、`decode_stats` 按顺序接到各列表上，再做与原来相同的统计汇总与读取计划重建。行的顺序不变，每个视图指向它所在的那个 Arrow 块的缓冲区，不再拷贝像素。

`UDFJIT_VIDEO_COLLECT_VIEWS=1` 把同样的分块取回单独用于管线原来的两段式计划（`worker_tensor_window_views`）：计划与 `_run_worker_tensor_window` 相同，只替换取回部分。融合窗口总是分块取回。

### 3.3 守卫与回退

分派函数按顺序检查，任何一项不满足就把窗口原样交给管线自己的 `_run_window`，并记下原因：

| 检查 | 不满足时的原因 |
| --- | --- |
| 管线函数的指纹（`_b2_query`、`_e_query`、`_make_b2`、`_make_e`、`_make_tensor_stage`、`_run_worker_tensor_window`、`_cls_kwargs`、`_binary_views`、`_struct_columns` 的规范化 AST 的 sha256）与记录值（`04fd61e`）一致 | 该函数名 |
| Daft 的版本是 0.7.2，且 `Func.__call__`、`ClsBase._daft_get_instance`、`ClsBase._daft_bind_method` 的指纹与记录值一致 | `daft_version_mismatch`、`daft_func_call_mismatch` 等 |
| 运行器是 Ray | `runner_not_ray` |
| 给出了 `worker_tensor_size`（worker 张量模式） | `no_worker_tensor_size` |
| 路线是 `b2` 或 `e` | `route_<名称>_unsupported` |

构建或运行替换窗口时抛出的任何异常同样回退到管线原来的窗口，原因记为 `exception_<异常名>`。管线模块、Daft 与数据都不被修改。

### 3.4 诊断计数器

设置 `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` 后，主进程每个窗口结束、每个融合 actor 每次调用结束，都把本进程的计数写到该目录的 `video-fused-<进程号>.json`：

| 字段 | 含义 |
| --- | --- |
| `windows_fused` / `windows_views_only` / `windows_original` | 本进程按融合、仅分块取回、管线原样处理的窗口数 |
| `batches_fused` | 融合窗口处理的 batch 数 |
| `fallbacks`、`fallback_reasons` | 回退次数与按原因的计数 |
| `fused_query_s`、`collect_s` | 融合查询与主进程取回的累计秒数 |
| `fused_calls`、`fused_batches`、`fused_decode_s`、`fused_assemble_s` | 融合 actor 的调用数、batch 数，以及在其中调用解码与组装批方法的累计秒数 |

管线自己的 `VOLC_ADS_UDF_TRACE=1` 打开时，融合 UDF 还在每次调用结束时以 `udfjit_fused` 为阶段名向管线的 UDF 轨迹追加一条记录，管线的窗口记录（`path_metrics.b2.windows[].udf_trace`）里因此能看到融合阶段。

### 3.5 与 python-udf-jit 现有做法的对应

| 做法 | 本模块 | 现有模块 |
| --- | --- | --- |
| 启动时安装，等目标模块导入完成后再挂钩 | `install_video_window_hook` 注册 `runner.ad_video_gop_dataloader` 的导入后钩子 | `install_filter_actor_pool_hook`、`install_minhash_union_find_hook` |
| `UDFJIT_` 开关，默认关闭，只在 `UDFJIT_MODE=auto` 下生效 | `fuse_requested`、`collect_views_requested` | `filter_actor_pool_requested`、`actor_dispatch_requested` |
| 在内存里替换管线仓库的函数，不改文件 | 替换 `_run_window` | 替换 `_make_filter_udf`、`propagate_min_labels` |
| 按源码指纹守卫，不匹配即回退 | `pipeline_source_matches`、`daft_seam_matches` | `compatibility.validate_daft_compatibility` |
| 失败时走原来的逻辑并计数 | `_fallback(reason)` | `events.try_emit(DecisionEvent(..., decision="fallback"))` |
| 诊断计数写到 `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` | `video-fused-<pid>.json` | `actor-dispatch-<pid>.json`、`lance-sink-<pid>.json`、`columnar-<pid>-<generation>.json` |
| 单元测试用 `unittest` 和手写的替身 | `tests/unit/integration/daft_ray/test_video_fused_window.py` | `test_actor_pool_dispatch.py` 等 |

## 4. 接口

| 环境变量 | 取值 | 作用 | 不设置时 |
| --- | --- | --- | --- |
| `UDFJIT_MODE` | `auto` | 两个开关都只在 `auto` 模式下生效 | `off`，不生效 |
| `UDFJIT_VIDEO_FUSE_DECODE_TENSOR` | `1` | 解码与张量组装融合为一个进程池，主进程分块取回 | `0`，使用管线原来的两段式计划 |
| `UDFJIT_VIDEO_COLLECT_VIEWS` | `1` | 管线原来的两段式计划下，主进程分块取回张量 | `0`，与管线一样 `combine_chunks` |
| `UDFJIT_VIDEO_FUSED_POOL` | `actors` 或 `tasks` | 融合 UDF 用解码 UDF 原来的进程池（默认），或不用进程池、在处理分区的 Ray 任务里执行并以 `udf_concurrency` 个分区并行 | `actors` |
| `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` | 可写目录 | 写出 `video-fused-<进程号>.json` | 不记录 |

## 5. 候选优化点

按预期收益排序。“验证到哪一步”写明实测所在的路线。

| 序号 | 作用的阶段 | 做法 | ARM 亲和 | 验证到哪一步 |
| --- | --- | --- | --- | --- |
| 1 | 解码与张量组装两个进程池 | 融合为一个 UDF（第 3.1 节），一个窗口只启动一个进程池，像素不跨进程 | 亲和：不改变任何计算，与架构无关 | 已实现；B2 路线在 204 实测，交替 3 次，哈希一致 |
| 2 | 主进程取回 | 分块取回，去掉 `combine_chunks` 的整体拷贝（第 3.2 节） | 亲和 | 已实现；B2 路线在 204 实测，交替 3 次，哈希一致 |
| 3 | 融合进程池的任务分配 | 与现有开关 `UDFJIT_ACTOR_POOL_DISPATCH=least-loaded` 叠加：每个任务交给在途任务最少的进程 | 亲和 | 已实现（复用现有模块）；B2 路线在 204 各运行 1 次，见第 6.3 节 |
| 4 | 融合 UDF 的执行方式 | `UDFJIT_VIDEO_FUSED_POOL=tasks`：不用进程池，在 Ray 任务里执行 | 亲和 | 已实现为可选值；B2 路线在 204 运行 1 次，见第 6.3 节 |
| 5 | 窗口开头的计划阶段 | 融合后一个窗口仍有约 5 秒在第一个 actor 开始工作之前（连接、读取计划、两次分组与分区在 Ray 上的多个阶段），每个阶段都有调度往返；可以把按 batch 的聚合提前到分区之前，减少一次洗牌。未实现 | 亲和 | 只有 204 上的时间线观测 |
| 6 | 缩放（`swscale_resize`） | 融合后每个目标帧的缩放仍是 worker 内最大的计算项（204 上每个目标 17.5 毫秒，占融合 actor 计算时间约 36%），由 PyAV 的 libswscale 完成，单线程。可评估的方向：确认所用 PyAV 轮子的 `swscale` 是否带 NEON 路径、在不改变输出的前提下多线程缩放。未实现 | 亲和（NEON） | 只有源码分析与分段计时 |
| 7 | 每个窗口的进程冷启动 | 融合后仍有每个窗口一次的进程池启动（204 上 actor 从第 5.3 秒到第 13.2 秒陆续就绪）。进一步的做法是让 Ray 预先启动的空闲工作进程预先导入 daft、lance、PyAV（`worker_process_setup_hook`），需要通过 `ray.init` 的运行时环境注入，改动面涉及整个 Ray 会话。未实现 | 亲和 | 只有时间线观测；DON-94 试过同类做法 |

没有采用的：B1 路线的解码本身（同事冻结的 `official.py`，本 issue 不改动）；取巧的做法（把计时段的工作挪到计时窗口之外、减少输出、跳过检查）。

## 6. 验证

### 6.1 单元测试

`tests/unit/integration/daft_ray/test_video_fused_window.py`，27 个用例，`unittest`，不需要 Daft、Ray 与管线仓库（分块取回的 3 个用例需要 pyarrow 与 numpy）。覆盖：开关只在 `auto` 模式下生效；安装、重复安装与卸载；分派在未请求、运行器不是 Ray、没有 `worker_tensor_size`、路线不支持、管线指纹不符、Daft 指纹不符、融合窗口抛异常时都回到管线原来的窗口并记下原因；融合窗口与仅分块取回的计数；融合 UDF 用解码 UDF 的 `batch_size` 分段、按字段顺序调用解码批方法、把整批解码输出一次交给组装批方法；进程池参数取自管线的 `_cls_kwargs`；分块取回与 `combine_chunks` 的提取结果一致，且视图落在各自的 Arrow 块里；诊断文件的字段。

运行：`PYTHONPATH=src python3.11 -m unittest tests.unit.integration.daft_ray.test_video_fused_window -v`。

### 6.2 204 上的实测（B2 路线）

**环境。** 204（鲲鹏 950，384 个逻辑处理器，与其他用户共用），Python 3.11.18、Daft 0.7.2、Ray 2.48.0、pylance 8.0.1、PyAV 17.1.0、PyArrow 22.0.0、numpy 1.26.4（在 `xarch204` 之上建立的虚拟环境），管线代码 `04fd61e`。线程策略与验收相同（`OMP_NUM_THREADS=1` 等全部为 1），`VOLC_ADS_UDF_TRACE=1`。

**负载。** 204 上只有 s0 档的关键帧（234 帧），`t10` 形状需要中间帧，无法构成请求，所以用 `r1` 形状：每个 batch 取当前、前一、前两个关键帧各 6 路相机，同样 18 个目标、同样的 `[3, 6, 704, 1280, 3]` 张量，与计时路径的差别只在历史帧的选取规则。s0 档共 37 个 batch（666 个目标）；把请求清单复制 8 份或 16 份并给 batch 重新编号，得到 296 个或 592 个 batch，放在一个计时窗口里（`--batches-per-query` 不限制）。解码、缩放、组装、取回的每个目标帧的工作量与真实数据相同。Ray 用 64 个处理器、32 个分区、`udf-concurrency 64`、`udf-batch-size 4`（验收是 168 / 84 / 168 / 4，按处理器数等比缩小）。

**交替对比（296 个 batch，5328 个目标帧）。** 三种配置交替运行 3 轮，第 1、3 轮的顺序是基线、仅分块取回、融合，第 2 轮相反。

| 配置 | 第 1 次 | 第 2 次 | 第 3 次 | 平均 | 其中主进程取回 |
| --- | --- | --- | --- | --- | --- |
| 基线（`UDFJIT_MODE` 未设置） | 43.88 | 40.65 | 36.28 | 40.3 | 4.18 |
| 仅分块取回（`UDFJIT_VIDEO_COLLECT_VIEWS=1`） | 35.74 | 36.90 | 37.39 | 36.7 | 0.12 |
| 融合（`UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1`） | 21.67 | 20.70 | 22.79 | 21.7 | 0.19 |

单位是计时窗口的墙钟秒（管线自己的 `rounds_wall_s`）。融合相对基线 1.85 倍。

**592 个 batch 的规模（各 1 次，另有一次 `UDFJIT_MODE=auto` 但不开视频开关的对照）。**

| 配置 | 窗口墙钟（秒） | 解码查询 | 主进程取回 | 窗口内平均忙核 |
| --- | --- | --- | --- | --- |
| 基线 | 89.06 | 76.72 | 12.17 | 26.3 |
| `auto` 模式、视频开关关闭（对照） | 87.92 | 76.47 | 11.27 | 26.3 |
| 融合 | 29.08 | 28.76 | 0.25 | 29.7 |

对照说明 python-udf-jit 已有的钩子在 `auto` 模式下对这条管线没有可测的开销。这个规模下融合前后的时间线（相对窗口开始的秒数）：基线的组装 actor 从 33.7 秒开始初始化、64.2 秒全部就绪、73.3 秒结束；融合后的 actor 从 5.3 秒开始、13.2 秒全部就绪、26.8 秒结束，解码 373 核秒、组装 210 核秒。

**正确性。** 每次运行管线自带的检查（`gates.all_ok`）全部通过：`targets_match_oracle`（每个目标帧缩放后的 sha256 与独立 oracle 一致）、`b2_gop_reuse`（每个唯一 GOP 恰好解码一次、每段合并区间恰好读一次）、`b2_decode_minimal`、`range_plan`、`execution_placement`、`rounds_consistent` 等。另外用 `cmp_results.py` 把每个优化配置的结果表与基线逐目标比较：`ad_video_target_results`（状态、失败码、`rgb_sha256`、`psnr_db`、流、帧号、GOP、宽高）、`ad_video_oracle`、`ad_video_requests` 三张表的全部行，以及 `ad_video_read_ranges` 的全部区间，全部一致（11 次运行，含基线自身的第 2、3 次）。

**内存。** 基线的两段式计划要同时持有解码中间结果（进入对象存储，并被聚合任务读入进程内存，一次运行里聚合进程持有 71 GB）、组装后的张量与主进程 `combine_chunks` 的副本；融合后只有张量进入对象存储，主进程不再拷贝。204 是共用机器，其他用户的内存占用当天从约 480 GB 升到 650 GB，592 个 batch 规模的基线运行两次因此被 Ray 的节点内存保护终止，这也是交替对比采用 296 个 batch 规模的原因。

### 6.3 其他两种执行方式（296 个 batch，各 1 次）

| 配置 | 窗口墙钟（秒） | 说明 |
| --- | --- | --- |
| 融合 + `UDFJIT_ACTOR_POOL_DISPATCH=least-loaded` | 21.56 | 任务交给在途任务最少的进程 |
| 融合 + `UDFJIT_VIDEO_FUSED_POOL=tasks` | 24.22 | 不用进程池，在 Ray 任务里执行 |

最少在途分配在这个规模下没有可测的差别（296 个 batch 只形成 74 到 112 次调用，分布在约 40 个进程上，负载本来就均匀）；不用进程池的方式比进程池慢 2.5 秒。所以默认值保持 `actors`，这两个可选值只作为实验记录。

### 6.4 没有验证的部分

- **引擎路线**没有在 204 上运行：引擎路线依赖 Lance 媒体引擎 fork 的构建产物，204 上没有，本次没有构建。融合对引擎路线的实现（按 batch 一行直接交给融合 UDF）与 B2 路线走同一段代码，只有单元测试覆盖。引擎路线的 `EngineDecoder.__init__` 每个 actor 都要打开媒体表并建立两个字典，融合后 actor 数减半，这部分冷启动也会减半，但没有实测。
- **B1 路线**没有运行，也没有实现融合（分派时按 `route_b1_unsupported` 回退）。它的结构与 B2 路线相同（按 (batch, stream) 一行、输入列 `group_stream` 与 `targets`），接入方式与 B2 路线一样，但它调用同事冻结的 `official.py`，本 issue 默认不改动。
- 第 5 节序号 5、6、7 的优化点只有时间线观测或源码分析，没有实现与实测。
- 204 上的处理器数（64）与验收（168）不同，窗口的 batch 数（296 或 592）也比验收（1500）少；典配规模下的提升幅度需要按验收配置重测。按时间线的构成推断，验收规模下两次进程池启动的间隔更长（典配里组装池的启动持续到第 70.8 秒），融合的相对收益不会小于 204 上测到的值，但这是推断。

## 7. 合入上游仓库的建议

1. 分支 `feat/video-fused-decode-tensor` 基于成员 fork 的 `feat/batch-udf-native-expression-and-minhash-union-find`（`1c29966`），后者又基于上游 `master` 的 `7055182`。本模块只依赖 `master` 已有的启动引导机制（`install_post_import_hook`）和 `compatibility.callable_fingerprint`，不依赖文本产线的四个模块；如果希望单独合入，可以把提交 `2d7ba54` 挑到 `master` 上，使能说明需要相应新增视频一节。
2. 合入前建议由维护者确认两点：在 `bootstrap_from_environment` 里新增一个导入后钩子是否符合他们对待第三方管线模块的约定（现有做法已经是替换 `runner.pipeline_builder` 等管线模块，所以应当一致）；`video_fused_window.py` 的英文模块说明是否满足仓库对文档的要求。
3. 合入后在验收配置（168 核、1500 个 batch）下重测引擎路线与 B1 路线，再决定是否把 B1 路线也接入融合。
