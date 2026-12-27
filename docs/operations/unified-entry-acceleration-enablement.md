# 统一入口管线加速使能说明

## 1. 文档信息

| 项目 | 内容 |
| --- | --- |
| 目的 | 说明如何让五项加速在统一入口（`scripts/pipelines/run_primary_pipeline.py`）下生效：批式 UDF 的原生表达式替换、MinHash 去重的并查集归组、过滤器的进程池、进程池任务的最少在途分配，以及 Lance 的并行写出（并行写出会改变输出文件的数量，暂不推荐，见第 9 节） |
| 适用代码 | 分支 `feat/batch-udf-native-expression-and-minhash-union-find`，基于 `master` 的 `7055182a29c`；视频窗口融合（第 3、5.7、8 节）在基于该分支的 `feat/video-fused-decode-tensor` 上 |
| 适用环境 | Python 3.14.3、Daft 0.7.2、Ray 2.55.0、PyArrow 22.0.0、pylance 7.0.0；也在与验收规格一致的软件版本（Python 3.11.18、Daft 0.7.2、Ray 2.48.0、PyArrow 22.0.0、pylance 8.0.1）上验证过，见 `docs/design/2026-12-21-acceptance-aligned-environment.md`；管线仓库 volc_operator_sim（`8bd1ac5fe410`） |
| 验证环境 | 204 服务器，按验收配置运行（`cross_arch` 档，168 核，168 个分区，内存数值按 204 的条件调小），FineWeb-Edu 前 10 万行和前 1000 万行；2026-12-21 起的 1000 万行数据在与验收规格一致的软件版本下测得 |
| 状态 | 实验性；未经 python-udf-jit 维护者审查 |

## 2. 五项加速分别做什么

- **原生表达式替换**：把与 Python UDF 语义相同的步骤换成 Daft 自带的运算。统一入口下 mapper 以批式 UDF 运行，本分支让替换在这种形态下也生效，并在原生计划执行成功后清除登记，避免 MinHash 去重后面的操作把清洗链重跑一遍。
- **MinHash 并查集归组**：去重的“归组”一步默认由标签传播完成：不在 Ray 集群上逐轮执行，就在管线自己的本地子进程里执行。两种情况下这一步都要几轮连接和分组，本分支在运行时把它换成并查集，分组结果不变，管线仓库的文件不需要修改。
- **过滤器进程池**：管线把语言识别和困惑度两个过滤器设置为“每个分区起一个新进程执行”，每个新进程都要重新加载模型（fastText 和 KenLM）。本分支让过滤器在常驻的进程池里执行，模型只加载一次，每一行仍然交给原来的过滤函数。
- **进程池任务的最少在途分配**：Daft 0.7.2 把进程池的每个任务随机交给池里的一个进程，不看它手头已有多少任务，一部分进程排队时另一部分空闲。本分支让每个任务交给在途任务最少的进程。执行任务的进程可能不同，任务本身和结果不变。
- **Lance 并行写出**：Daft 写出 Lance 时由一个进程逐个分区串行写出，验收配置下每个进程只能用一个线程。本分支把每个分区的写出分给几个单线程进程并行完成，最后仍由 Daft 一次性提交，行和顺序不变。并行写出让每个分区变成多个文件（1000 万行、8 个写出进程时是 1352 个文件，不启用时是 169 个），所以暂不推荐，见第 9 节。

## 3. 开关一览

所有开关都是环境变量，需要传到运行管线的容器里。

| 环境变量 | 取值 | 作用 | 不设置时 |
| --- | --- | --- | --- |
| `UDFJIT_MODE` | `auto` | 总开关。五项加速都只在 `auto` 模式下生效 | `off`，全部不生效 |
| `UDFJIT_MANIFEST_PATH` | 清单文件的路径 | `auto` 模式需要的兼容性清单，路径必须是容器内能访问的路径 | 未设置时钩子不安装 |
| `UDFJIT_COLUMNAR` | `1` 或 `native-expr` | 启用原生表达式替换 | `0`，不替换 |
| `UDFJIT_FINEWEB_LINKS_LOWERING` | `1` | 允许替换“去链接” | `0`，该步骤保留 Python |
| `UDFJIT_FINEWEB_COPYRIGHT_LOWERING` | `1` | 允许替换“去版权” | `0`，该步骤保留 Python |
| `UDFJIT_JOIN_TRANSLATE_LOWERING` | `1` | 允许替换“空白规范化”（Data-Juicer 官方实现） | `0`，该步骤保留 Python |
| `UDFJIT_FINEWEB_LANGUAGE_ID_LOWERING` | `1` | 允许替换“语言识别过滤” | `0`，该步骤保留 Python |
| `UDFJIT_EMAIL_LOWERING` | `1` | 允许替换“去邮箱” | `0`，该步骤保留 Python |
| `UDFJIT_ALPHANUMERIC_RATIO_LOWERING` | `1` | 允许替换“字母数字占比过滤” | `0`，该步骤保留 Python |
| `UDFJIT_MINHASH_UNION_FIND` | `1` | MinHash 归组改用并查集。管线在 Ray 集群上归组，或者在本地子进程里归组，两种配置下都生效 | `0`，使用管线的默认做法 |
| `UDFJIT_FILTER_ACTOR_POOL` | `1` | 逐行执行的 Python 过滤器改为在常驻进程池里执行，模型只加载一次 | `0`，过滤器保持逐行执行 |
| `UDFJIT_FILTER_ACTOR_POOL_SIZE` | 正整数 | 每个过滤器进程池的进程数 | `5` |
| `UDFJIT_FILTER_ACTOR_POOL_CPUS` | 正小数 | 每个过滤器进程在调度时占用的处理器数，只影响调度，不限制实际用量 | 不设置时每个进程按 1 个处理器调度 |
| `UDFJIT_ACTOR_POOL_DISPATCH` | `least-loaded` | Daft 进程池的每个任务交给在途任务最少的进程 | 不设置时使用 Daft 原来的随机分配 |
| `UDFJIT_LANCE_SINK_WORKERS` | 2 或更大的整数 | 写出 Lance 的进程数。每个分区最多切成这么多片并行写出，每片是一个文件。暂不推荐，见第 9 节 | 不设置时由一个进程串行写出，每个分区一个文件 |
| `UDFJIT_LANCE_SINK_MIN_ROWS` | 正整数 | 并行写出时每片的最少行数 | `4096` |
| `UDFJIT_VIDEO_FUSE_DECODE_TENSOR` | `1` | ADS 视频 dataloader 的解码 UDF 与张量组装 UDF 融合为一个进程池，像素不跨进程，主进程分块取回张量。只对 Ray 下的 worker 张量模式、`b2` 与 `e` 两条路线生效，其他情况走管线原来的窗口 | `0`，使用管线原来的两段式计划 |
| `UDFJIT_VIDEO_COLLECT_VIEWS` | `1` | 管线原来的两段式计划下，主进程按 Arrow 块取张量的只读视图，不再整体拷贝 | `0`，与管线一样先 `combine_chunks` |
| `UDFJIT_VIDEO_FUSED_POOL` | `actors` 或 `tasks` | 融合 UDF 用解码 UDF 原来的进程池（默认），或者不用进程池、在 Ray 任务里执行。`tasks` 在 204 上更慢，只作实验 | `actors` |
| `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` | 一个可写的目录 | 把替换计划、并行写出、任务分配和视频窗口融合的计数写到这个目录，用于确认生效 | 不记录 |
| `UDFJIT_DIAGNOSTICS` | `off` | 关闭深度诊断。测量性能时保持关闭 | `off` |
| `PYTHONJITUDFDIAGNOSTICS` | `0` | 同上，工作进程一侧的开关 | 不设置 |

没有列入上表的替换（去 HTML、标点规范化、长度过滤等）在 `UDFJIT_COLUMNAR` 打开后默认生效，不需要单独的开关。

## 4. 使能步骤

第一次接触、手头只有管线代码仓库时，先看《从管线代码仓到启用加速：分步操作手册》
（`unified-entry-acceleration-quickstart.md`）。它从构建运行环境的镜像、下载模型和数据开始，一步一步做到启动和确认生效，
下面各节的命令是它的后一半。

下面的命令以 204 上的目录为例。`<udfjit>` 指 python-udf-jit 的检出目录，`<pipeline>` 指管线仓库 volc_operator_sim 的目录，`<out>` 指输出目录。

### 第 1 步：取得包含本分支代码的环境

有两种方式，选一种。

**方式 A：重建镜像（正式使用时采用）。** 在本分支上按仓库现有的方式构建镜像（`docker/scalar-piercing/`）。启动引导文件 `python-udf-jit-bootstrap.pth` 由镜像构建过程安装，内容不需要改动。构建完成后用下面的命令确认：

```bash
docker run --rm --entrypoint bash <镜像名> -lc \
  'cat /opt/python314/lib/python3.14/site-packages/python-udf-jit-bootstrap.pth'
```

应该只有一行，以 `import python_udf_jit.bootstrap` 开头，并包含 `bootstrap_from_environment()`。再确认代码是本分支的版本：

```bash
docker run --rm --entrypoint bash <镜像名> -lc \
  'python3.14 -c "import python_udf_jit.integration.daft_ray.minhash_union_find as m; print(m.ENV_MINHASH_UNION_FIND)"'
```

应该输出 `UDFJIT_MINHASH_UNION_FIND`。如果提示找不到模块，说明镜像里的代码不包含本分支。

**方式 B：不重建镜像，挂载分支的源码。** 在 204 上检出分支：

```bash
cd /home/dyf
git clone -b feat/batch-udf-native-expression-and-minhash-union-find \
  https://github.com/Akazamzarak-nacl/python-udf-jit.git udfjit-accel
```

启动容器时把整个检出目录挂进去，并把它的 `src` 目录放到 `PYTHONPATH` 的最前面（命令见第 3 步）。

### 第 2 步：设置环境变量

把下面这些变量用 `docker run` 的 `-e` 参数传给容器。在宿主机上先定义，后面直接引用：

```bash
export UDFJIT_MODE=auto
export UDFJIT_COLUMNAR=1
export UDFJIT_MANIFEST_PATH=/opt/udfjit/config/scalar-piercing-manifest.json
export UDFJIT_FINEWEB_LINKS_LOWERING=1
export UDFJIT_FINEWEB_COPYRIGHT_LOWERING=1
export UDFJIT_JOIN_TRANSLATE_LOWERING=1
export UDFJIT_FINEWEB_LANGUAGE_ID_LOWERING=1
export UDFJIT_ALPHANUMERIC_RATIO_LOWERING=1
export UDFJIT_EMAIL_LOWERING=1
export UDFJIT_MINHASH_UNION_FIND=1
export UDFJIT_FILTER_ACTOR_POOL=1
export UDFJIT_FILTER_ACTOR_POOL_SIZE=168
export UDFJIT_FILTER_ACTOR_POOL_CPUS=0.375
export UDFJIT_ACTOR_POOL_DISPATCH=least-loaded
export UDFJIT_DIAGNOSTICS=off
export PYTHONJITUDFDIAGNOSTICS=0
```

`UDFJIT_MANIFEST_PATH` 要填容器内的路径。上面对应的是把分支的检出目录挂载到容器 `/opt/udfjit` 的写法。

过滤器进程池的两个取值对应 168 核的验收配置：两个过滤器进程池各 168 个进程，每个进程按 0.375 个处理器调度，合计占用 126 个处理器的配额，与 mapper 进程池相加不超过 168。核数不是 168 时，把 `UDFJIT_FILTER_ACTOR_POOL_SIZE` 改成与分区数相同，并把 `UDFJIT_FILTER_ACTOR_POOL_CPUS` 按“63 除以进程数”计算。

上面的变量不包含 Lance 并行写出：并行写出会让每个分区变成多个文件，输出文件的个数与不启用时不同，暂时不要在正式运行里打开。确实需要时再加上 `UDFJIT_LANCE_SINK_WORKERS=8` 和 `UDFJIT_LANCE_SINK_MIN_ROWS=1024`，并在启动命令里加上对应的两个 `-e` 参数。

### 第 3 步：通过统一入口启动

下面是一次完整的启动命令。除标注“加速相关”的几行外，其余与不启用加速时相同。

```bash
docker run --rm --network none --cpuset-cpus 0-383 --cpuset-mems 0-3 \
  --shm-size=48g --memory=96g --entrypoint bash \
  -v /home/dyf/don102-v1-204:/work/don102 \
  -v /home/sunrui/udf-jit-bench/de_bench_txt02/fixtures/primary7:/work/don102/ua/run/data/fixtures/primary7:ro \
  -v /home/sunrui/udf-jit-bench/models:/models:ro \
  -v /home/dyf/don102-v1-204/bin/lscpu:/usr/local/bin/lscpu:ro \
  -v /home/dyf/udfjit-accel:/opt/udfjit:ro \
  -w /work/don102/ua/volc_204b \
  -e PYTHONPATH=/opt/udfjit/src:/work/don102/ua/volc_204b \
  -e VOLC_DE_BENCH_ROOT=/work/don102/ua/run/data \
  -e VOLC_REAL_TEXT_OPS=0 -e DATA_JUICER_MODELS_CACHE=/models -e NLTK_DATA=/models/nltk_data \
  -e PYTHONHASHSEED=0 \
  -e UDFJIT_MODE -e UDFJIT_COLUMNAR -e UDFJIT_MANIFEST_PATH \
  -e UDFJIT_FINEWEB_LINKS_LOWERING -e UDFJIT_FINEWEB_COPYRIGHT_LOWERING \
  -e UDFJIT_JOIN_TRANSLATE_LOWERING -e UDFJIT_FINEWEB_LANGUAGE_ID_LOWERING \
  -e UDFJIT_ALPHANUMERIC_RATIO_LOWERING -e UDFJIT_EMAIL_LOWERING \
  -e UDFJIT_MINHASH_UNION_FIND -e UDFJIT_FILTER_ACTOR_POOL -e UDFJIT_FILTER_ACTOR_POOL_SIZE \
  -e UDFJIT_FILTER_ACTOR_POOL_CPUS -e UDFJIT_ACTOR_POOL_DISPATCH -e UDFJIT_DIAGNOSTICS -e PYTHONJITUDFDIAGNOSTICS \
  -e UDFJIT_COLUMNAR_DIAGNOSTIC_DIR=/work/don102/ua/run/diag \
  python-udf-jit-volc:u13-stock-ft -lc \
  "python3.14 scripts/pipelines/run_primary_pipeline.py text --profile cross_arch --out-dir /work/don102/ua/run/out"
```

说明：

- `-e 名称` 不带值时，Docker 会把宿主机上同名的环境变量传进容器。
- `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` 那一行可以省略；省略后不记录替换计划，其余行为相同。
- 统一入口的启动脚本只清理以 `VOLC_` 开头的实验变量和少数 Ray 变量，`UDFJIT_` 开头的变量会原样传给管线进程。
- 采用方式 A（镜像里已有本分支代码）时，去掉挂载 `/opt/udfjit` 的那一行，并把 `PYTHONPATH` 中的 `/opt/udfjit/src:` 去掉，`UDFJIT_MANIFEST_PATH` 改成镜像内清单文件的实际路径。
- 要在与验收规格一致的软件版本下运行，把启动命令末尾的 `python3.14` 换成 Python 3.11.18 环境的解释器路径（204 上是 `/work/don102/envs/acc311/bin/python`），其余不变。这个环境自带同样的启动引导文件。环境的版本和建立方法见 `docs/design/2026-12-21-acceptance-aligned-environment.md`。

### 按验收基线的调优参数启动

验收基线（`baselines/v1/cases/kunpeng950/BM-TXT-02.md`）启动时通过 `--tuning` 传入调优参数。上面的命令没有带这些参数，MinHash 归组会在 Ray 集群上执行，比验收基线慢很多。要与验收基线的运行方式保持一致，把下面的内容保存为文件，并在启动命令的 `--profile cross_arch` 之后加上 `--tuning <这个文件>`：

```json
{"profile": {"into_partitions": 168}, "env": {"VOLC_DEDUP_NATIVE_PROPAGATION": 1, "VOLC_DEDUP_NATIVE_THREADS": 168, "RAYON_NUM_THREADS": 168, "TOKIO_WORKER_THREADS": 168, "VOLC_PROCESS_UDF_OPS": "language_id_score_filter,perplexity_filter,download_file_mapper,image_shape_filter,image_aspect_ratio_filter,image_size_filter,image_blur_mapper,image_deduplicator,image_clip_vectorize_mapper,text_length_filter,alphanumeric_filter"}}
```

这份内容与验收基线第 5 节的调优参数相同。只有在核数不是 168 的机器上，才需要把三个线程数改成实际的核数（例如 42 核时改成 42，并把 `into_partitions` 也改成 42）。在这种配置下，管线使用自己的本地子进程做归组；`UDFJIT_MINHASH_UNION_FIND=1` 同样生效，归组改为在管线进程里用并查集完成，不再启动子进程。

204 无法完全满足验收基线的内存要求（1344 GiB 内存、600 GiB 对象存储，204 整机只有 753 GiB）。在 204 上按验收配置运行时，需要把档位配置里的 `total_gb` 和 `object_store_gb` 调小，并给容器设置内存上限；其余参数保持不变。

## 5. 确认生效

### 5.1 确认并查集归组已生效

```bash
python3 - <<'PY'
import glob, json
report = json.load(open(glob.glob("<out>/artifacts/*.json")[0]))
barrier = report["metrics"]["eager_barriers"][0]
print("归组耗时(秒):", round(barrier["component_propagation_s"], 3))
print({key: value for key, value in barrier.items() if key.startswith("union_find_")})
PY
```

输出里出现 `union_find_documents`、`union_find_buckets_merged` 等字段，说明并查集已生效；这时 `propagation_backend` 是 `union_find`，1000 万篇文档时 `component_propagation_s` 在 1 分钟以内。没有生效时，这个字段是 `native_subprocess`（本地子进程归组，1000 万篇文档时约 110 秒），也没有 `union_find_` 开头的字段。

### 5.2 确认原生表达式替换已生效

前提是启动时设置了 `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR`。把下面的 `<诊断目录>` 换成它的值。

```bash
python3 - <<'PY'
import glob, json
counters = {}
for path in glob.glob("<诊断目录>/*.json"):
    for key, value in json.load(open(path))["counters"].items():
        counters[key] = counters.get(key, 0) + value
print({key: value for key, value in sorted(counters.items()) if key.endswith("_plans")})
print("守卫检查:", counters.get("native_expression_guard_checks"),
      "回退重建:", counters.get("native_expression_fallback_rebuilds"))
PY
```

以 `_plans` 结尾的字段是各类替换计划的数量，守卫检查的次数应与计划总数相同，回退重建应为 0。

语言识别过滤的开关 `UDFJIT_FINEWEB_LANGUAGE_ID_LOWERING` 只对管线自带的简易语言识别实现生效。统一入口使用的任务文件设置了 `official_text_ops: true`，这时语言识别过滤调用 fastText 模型，没有对应的原生表达式，开关打开也不会被替换。

### 5.4 确认过滤器进程池已生效

前提同 5.2。在 5.2 的脚本末尾加上一行：

```bash
python3 - <<'PY'
import glob, json
counters = {}
for path in glob.glob("<诊断目录>/*.json"):
    for key, value in json.load(open(path))["counters"].items():
        counters[key] = counters.get(key, 0) + value
print("进入进程池的过滤器个数:", counters.get("filter_actor_pool_udfs"))
PY
```

打开第 4 节的全部开关时，在这条管线上应输出 2（语言识别和困惑度两个过滤器）。字母数字占比过滤被原生表达式替换，不再进入进程池；关闭它的替换开关 `UDFJIT_ALPHANUMERIC_RATIO_LOWERING` 时输出 3。

### 5.5 确认 Lance 并行写出已生效

前提同 5.2。并行写出生效时，诊断目录里会有名为 `lance-sink-<进程号>.json` 的文件，例如：

```json
{"calls": 169, "parallel_calls": 169, "slices": 1352, "rows": 9448043, "ship_s": 31.8, "wait_s": 1423.3, "workers": 8}
```

`parallel_calls` 是被拆成多片并行写出的微分区数，`slices` 是总共写出的片段数。没有这个文件，说明写出仍然是串行的。

### 5.6 确认进程池任务分配已生效

前提同 5.2。分配生效时，诊断目录里会有名为 `actor-dispatch-<进程号>.json` 的文件。为进程池分配任务的那个进程写出的文件里，`routed` 是经注册 actor 分配的任务数，`kept` 是仍然按 Daft 原来的方式分配的任务数，`pool_totals` 是按进程序号统计的、这个进程交给各进程的任务数。

```bash
python3 - <<'PY'
import glob, json
routed = kept = 0
for path in glob.glob("<诊断目录>/actor-dispatch-*.json"):
    body = json.load(open(path))
    routed += body["routed"]
    kept += body["kept"]
print("经注册 actor 分配的任务:", routed, " 按 Daft 原来的方式分配的任务:", kept)
PY
```

在这条管线上 `kept` 应为 0。把各进程的任务数按阶段分开看，过滤器进程池的 168 个进程应当各分到 1 个分区。

### 5.3 查看还剩几个 Python mapper 阶段

```bash
tr '\r' '\n' < <out>/pipeline.log | grep -m1 -o 'InMemoryScan->[^:]*DistributedActorPoolProject[^:]*' \
  | grep -o DistributedActorPoolProject | wc -l
```

关闭加速时是 7；启用的替换越多，这个数字越小。

### 5.7 确认视频窗口融合已生效

视频窗口融合在分支 `feat/video-fused-decode-tensor` 上，它基于本分支，见 `docs/design/2026-12-27-video-fused-decode-tensor.md`。前提是 `UDFJIT_MODE=auto`、`UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1`，并且设置了 `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR`。生效时，诊断目录里有名为 `video-fused-<进程号>.json` 的文件；主进程写出的那个文件里 `windows_fused` 是按融合方式处理的窗口数，`batches_fused` 是处理的 batch 数，`fallbacks` 是回退到管线原来窗口的次数。

```bash
python3 - <<'PY'
import glob, json
fused = batches = fallbacks = 0
for path in glob.glob("<诊断目录>/video-fused-*.json"):
    body = json.load(open(path))
    fused += body["windows_fused"]
    batches += body["batches_fused"]
    fallbacks += body["fallbacks"]
    if body["fallback_reasons"]:
        print("回退原因:", body["fallback_reasons"])
print("融合处理的窗口:", fused, " batch:", batches, " 回退:", fallbacks)
PY
```

融合生效时 `fallbacks` 为 0。每个融合进程写出的文件里 `fused_decode_s` 与 `fused_assemble_s` 是它在解码与组装上分别用去的秒数。回退原因里出现某个管线函数名（例如 `_make_b2`），说明管线代码已经更新，需要重新核对设计说明第 3.3 节的指纹；出现 `runner_not_ray` 或 `no_worker_tensor_size`，说明这次运行不在融合覆盖的范围内。管线自己的 `VOLC_ADS_UDF_TRACE=1` 打开时，结果文件里每个窗口的 `udf_trace` 会多出一个 `udfjit_fused` 阶段。

## 6. 关闭与回退

| 目标 | 做法 |
| --- | --- |
| 五项加速全部关闭 | 去掉所有 `UDFJIT_` 变量，或把 `UDFJIT_MODE` 设为 `off` |
| 只关闭并查集归组 | 去掉 `UDFJIT_MINHASH_UNION_FIND`，或把它设为 `0` |
| 只关闭过滤器进程池 | 去掉 `UDFJIT_FILTER_ACTOR_POOL`，或把它设为 `0` |
| 只关闭进程池任务的最少在途分配 | 去掉 `UDFJIT_ACTOR_POOL_DISPATCH`，或把它设为 `off` |
| 只关闭原生表达式替换 | 把 `UDFJIT_COLUMNAR` 设为 `0` |
| 只关闭 Lance 并行写出 | 去掉 `UDFJIT_LANCE_SINK_WORKERS`，或把它设为 `0` 或 `1` |
| 只关闭视频窗口融合 | 去掉 `UDFJIT_VIDEO_FUSE_DECODE_TENSOR`，或把它设为 `0`；`UDFJIT_VIDEO_COLLECT_VIEWS=1` 仍然有效 |
| 只关闭视频窗口的分块取回 | 去掉 `UDFJIT_VIDEO_COLLECT_VIEWS`，或把它设为 `0`；融合窗口始终分块取回 |
| 恢复某一个被替换的步骤 | 把对应的 `*_LOWERING` 变量设为 `0` |

环境变量在进程启动时读取，修改后需要重新启动作业。

另外，管线在本地子进程里归组（`VOLC_DEDUP_NATIVE_PROPAGATION=1`）时，并查集同样生效，见 5.1。

## 7. 运行测试

```bash
cd <udfjit>
PYTHONPATH=src python3.14 -m unittest tests.unit.integration.daft_ray.test_minhash_union_find -v
PYTHONPATH=src python3.14 -m unittest tests.unit.integration.daft_ray.test_filter_actor_pool -v
PYTHONPATH=src python3.14 -m unittest tests.unit.integration.daft_ray.test_legacy_batch_native_expression -v
PYTHONPATH=src python3.14 -m unittest tests.unit.integration.daft_ray.test_lance_parallel_sink -v
PYTHONPATH=src python3.14 -m unittest tests.unit.integration.daft_ray.test_actor_pool_dispatch -v
PYTHONPATH=src python3.14 -m unittest tests.unit.integration.daft_ray.test_video_fused_window -v
```

这六个文件是基于 `unittest` 的测试，不需要安装 pytest。后四个文件需要 Daft，Lance 并行写出的测试还需要 pyarrow 和 pylance，任务分配的最后一个测试还需要 Ray，批式 UDF 替换的测试还安装捕获层钩子，需要在前面表格所列的锁定环境中运行；视频窗口融合的测试不需要 Daft、Ray 和管线仓库，只有分块取回的三个用例需要 pyarrow 和 numpy。把命令里的 `python3.14` 换成 Python 3.11.18 环境的解释器，可以在与验收规格一致的软件版本下运行这些测试。

## 8. 性能数据

**按验收规模运行（1000 万行），2026-12-21 的交替对比，软件版本与验收规格一致。** 环境是 Python 3.11.18、Daft 0.7.2、Ray 2.48.0、PyArrow 22.0.0、pylance 8.0.1，建立方法见 `docs/design/2026-12-21-acceptance-aligned-environment.md`。配置与验收文档相同：`cross_arch` 档，168 核，168 个分区，验收文档第 5 节的调优参数，前 1000 万行数据。“关闭捕获层”是 `UDFJIT_MODE=off`；“最终配置”是 8 项原生表达式替换、过滤器进程池（每池 168 个进程，每进程 0.375 个处理器）、`UDFJIT_MINHASH_UNION_FIND=1` 和 `UDFJIT_ACTOR_POOL_DISPATCH=least-loaded`，Lance 按原来的方式串行写出。

两种配置交替运行了 4 对，每一对先运行关闭捕获层，后运行最终配置。第 1 对的两次运行之间夹着一次别的运行，其余 3 对前后相接。下表是各阶段的平均值，括号里是最小值到最大值。

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 签名 | LSH 分桶 | 连通分量传播 | 切分与写出 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 关闭捕获层 | 4 | 925.2 秒（905.9 到 936.4） | 414.2 秒（402.0 到 429.4） | 17.1 秒 | 7.0 秒 | 119.6 秒（116.7 到 122.9） | 363.4 秒（357.1 到 370.7） |
| 最终配置 | 4 | 712.5 秒（697.2 到 719.6） | 267.6 秒（257.8 到 277.0） | 16.1 秒 | 6.7 秒 | 45.9 秒（45.6 到 46.2） | 372.3 秒（367.2 到 377.9） |
| 最终配置相对关闭捕获层 | | 少 23.0% | 少 35.4% | 少 1.0 秒 | 少 0.3 秒 | 少 61.6% | 多 8.9 秒 |

- 逐对比较，端到端分别少 20.6%（第 1 对，两次运行不相邻）、22.6%、25.5%、23.2%。
- 验收文档记录的端到端耗时是 846.7 秒，最终配置的平均值比它少 134.2 秒（15.8%）。两者仍然不同的地方列在第 9 节。
- 任务分配的作用：不带 `UDFJIT_ACTOR_POOL_DISPATCH`、其余相同的配置运行了 1 次，总耗时 762.3 秒，清洗和过滤 321.5 秒。带上之后，清洗和过滤平均 267.6 秒，少了约 54 秒。
- 四次最终配置的运行里，过滤器进程池的任务全部经过注册 actor 分配，没有回退到原来的分配方式；168 个过滤器进程各分到 1 个分区的过滤任务，见 5.6。
- 八次运行（关闭捕获层 4 次，最终配置 4 次）的输出都是 9,448,043 行，与验收文档的输出行数一致；行的集合相同，每个文件包含的行数与关闭捕获层时一一对应。输出文件逐个比较的结果见 `docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md` 第 10 节。
- 清洗和过滤一段剩下的约 268 秒里，约 205 秒是清洗的 mapper 链本身：DON-104 的消融实验测得不带过滤器时这一段是 205.4 秒（2026-12-20，Python 3.14 环境）。mapper 进程池的进程数由验收配置决定，任务分配不改变它。

**最终配置加上 Lance 并行写出（1 次）。** 在最终配置上再加 `UDFJIT_LANCE_SINK_WORKERS=8`、`UDFJIT_LANCE_SINK_MIN_ROWS=1024`：总耗时 442.2 秒，其中切分与写出 92.4 秒，输出是 1352 个文件。它比最终配置少约 270 秒，但输出文件的数量和每个文件包含的行数与原版不同，所以没有列入最终配置；是否采用由成员决定。

**按验收规模运行（1000 万行），2026-12-20 的交替对比，Python 3.14 环境。** 这一节的“本轮最优”包含了 Lance 并行写出。并行写出会改变输出文件的数量，2026-12-21 起不再列入推荐配置，原因见第 9 节和 `docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md` 第 10 节。下表保留当时的测量结果，供对照。

配置与验收文档相同：`cross_arch` 档，168 核，168 个分区，验收文档第 5 节的调优参数，验收使用的数据（前 1000 万行，用仓库的建表脚本在 204 上生成，文本摘要值与验收文档相同）。“优化前”关闭捕获层；“上一轮最优”是 8 项原生表达式替换加过滤器进程池（每池 168 个进程，每进程 0.375 个处理器）；“本轮最优”在上一轮最优的基础上加上并查集归组和 Lance 并行写出（`UDFJIT_MINHASH_UNION_FIND=1`、`UDFJIT_LANCE_SINK_WORKERS=8`、`UDFJIT_LANCE_SINK_MIN_ROWS=1024`）。

“优化前”和“本轮最优”交替运行了 4 对；“上一轮最优”的数据来自当天早些时候的 7 次运行，没有参与交替对比。下表是各阶段的平均值。

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 签名 | LSH 分桶 | 连通分量传播 | 切分与写出 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 优化前（`UDFJIT_MODE=off`） | 4 | 904.2 秒 | 399.8 秒 | 17.4 秒 | 6.2 秒 | 114.5 秒 | 359.2 秒 |
| 上一轮最优 | 7 | 870.2 秒 | 357.7 秒 | 约 18 秒 | 约 6 秒 | 约 116 秒 | 约 365 秒 |
| 本轮最优 | 4 | 522.9 秒 | 335.1 秒 | 19.3 秒 | 6.2 秒 | 51.0 秒 | 104.4 秒 |

- 本轮最优相对优化前：端到端快 42.2%（1.73 倍），切分与写出快 70.9%，连通分量传播快 55.4%，清洗和过滤快 16.2%。逐对比较分别是快 40.4%、42.1%、41.2%、44.8%。
- 本轮最优相对上一轮最优：端到端快 39.9%（1.66 倍）。收益来自两处：切分与写出少约 260 秒（Lance 并行写出），连通分量传播少约 65 秒（并查集）。
- 本轮做过输出比对的 11 次运行（交替对比的 8 次，以及此前的 3 次）输出逐行相同，都是 9448043 行，与验收文档的输出行数一致。启用 Lance 并行写出后输出是 1352 个文件，不启用时是 169 个。
- 本轮最优下清洗和过滤占端到端的 64%，是剩下最大的一段。
- 与验收文档的对照：验收文档的总耗时是 846.7 秒。各阶段的次序相同。两者的差别在于内存数值（这里按 204 的条件调小）、软件版本（这里是 Python 3.14）以及 204 上同时运行的其他任务，逐项见设计说明 `docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md` 第 7 节。
- 各阶段的耗时去向、清洗和过滤一段负载不均的原因，以及一次没有采用的尝试，见同一份设计说明。

**按验收规模运行（1000 万行），2026-12-20 上一轮的结果。** 两种配置都不改动 MinHash 归组，各运行 7 次。

| 配置 | 总耗时 | 清洗和过滤 |
| --- | --- | --- |
| 优化前（`UDFJIT_MODE=off`） | 938.5 秒 | 425.1 秒 |
| 上一轮最优 | 870.2 秒 | 357.7 秒 |

- 端到端快 7.3%，清洗和过滤快 15.9%。交替运行的 4 对单独比较：933.0 秒对 876.1 秒，快 6.1%。
- 过滤器进程池的参数各试过 1 次的另外两组：每进程 0.4375 个处理器时 894.7 秒，每池 336 个进程时 841.5 秒，都没有明显优于每池 168 个进程、每进程 0.375 个处理器。

**按验收规模运行（1000 万行），2026-12-18 的结果（当时过滤器进程池只有 42 个进程）。** 配置与验收文档相同。运行在 204 上完成，各次运行的平均值如下。

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 签名 | LSH 分桶 | 连通分量传播 | 切分与写出 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 优化前（`UDFJIT_MODE=off`） | 2 | 957.7 秒 | 440.1 秒 | 18.4 秒 | 6.5 秒 | 119.4 秒 | 366.4 秒 |
| 优化后：只启用原生表达式替换 | 2 | 956.8 秒 | 433.5 秒 | 26.1 秒 | 6.7 秒 | 119.7 秒 | 364.0 秒 |
| 优化后：原生表达式替换，加过滤器进程池（每个池 42 个进程） | 1 | 1093.0 秒 | 579.2 秒 | 19.4 秒 | 6.2 秒 | 119.0 秒 | 362.4 秒 |

- 在验收规模下，原生表达式替换没有带来端到端的收益：总耗时基本不变（957.7 秒对 956.8 秒），清洗和过滤只少了 6.6 秒。输出与优化前逐行相同，都是 9448043 行，与验收文档的输出行数相同。
- 过滤器进程池在验收规模下起反作用：总耗时多了 135 秒。验收配置下每个过滤器按分区启动子进程，168 个分区同时执行；进程池只有 42 个进程，并行度下降了。每池 5 个进程的默认值更慢，运行 28 分钟后仍停在清洗阶段，这次运行被中止，没有计入。
- 与验收文档的对照：验收文档的总耗时是 846.7 秒，这里优化前是 957.7 秒，慢约 13%。各阶段的次序相同：清洗和过滤、切分与写出各占四成左右，连通分量传播占一成左右，传播都是 6 轮。两者的差别在于软件版本（这里是 Python 3.14）以及 204 上同时运行的其他任务。
- 这次运行需要的内存：容器内存在清洗阶段最高达到约 270 GiB。204 的内存数值因此调小，并把开机时预留、当时无人使用的 376 GiB 大页内存临时调小后才有足够空间。运行结束后已把大页内存调回，见第 9 节。
- 10 万行上的收益不能换算到验收规模。这是根据两组数据的差别做出的推断：10 万行时每个分区只有约 600 行，启动进程和加载模型的固定开销很可能是主要部分；1000 万行时每个分区的计算量是它的 100 倍，固定开销的占比要小得多。

**验收规模下收益很小的原因（消融实验，各 1 次，1000 万行，其余配置与验收文档相同）。** 清洗和过滤这一段的耗时如下。

| 配置 | 清洗 mapper | 四个过滤器 | 清洗和过滤 |
| --- | --- | --- | --- |
| 优化前 | 7 个 Python mapper | 不运行 | 271.6 秒 |
| 优化前 | 7 个 Python mapper | 运行 | 440.1 秒（3 次平均） |
| 优化后 | 2 个 Python mapper，5 个原生表达式 | 不运行 | 205.4 秒 |
| 优化后 | 2 个 Python mapper，5 个原生表达式 | 运行 | 433.5 秒（2 次平均） |

- 原生表达式替换对 mapper 这部分是有效的：不带过滤器时，这一段从 271.6 秒降到 205.4 秒，少了 24%。
- 四个过滤器决定了这一段何时结束。带上过滤器后，优化前是 440.1 秒，优化后是 433.5 秒，两者接近。也就是说，mapper 提前做完之后，过滤器还要继续运行一段时间，这一段的结束时间由过滤器决定。
- 过滤器的工作量比七个 mapper 加起来还大。下表是单个进程处理 20 万篇文档测得的 CPU 时间，按比例换算到 1000 万篇。

| 操作 | 每 1000 万篇的 CPU 时间 |
| --- | --- |
| 7 个 Python mapper 合计 | 7662 秒 |
| 其中被替换的 5 个（Python） | 5731 秒 |
| 这 5 个对应的 Daft 原生表达式（单线程） | 630 秒 |
| 4 个过滤器合计（Python） | 13347 秒，其中困惑度过滤 8237 秒、语言识别过滤 2962 秒、字母数字比例过滤 2144 秒 |

- Daft 原生表达式确实比 Python UDF 省 CPU：同样 5 个操作，原生表达式的 CPU 时间约为 Python 的九分之一，抽查的前 2000 篇文档结果一致。
- 验收配置下，过滤器按分区各起一个子进程，以逐行调用的方式执行。运行期间按进程类型统计 CPU 时间：过滤器的子进程消耗 470 到 523 核·分钟，mapper 的 actor 进程消耗 83 到 242 核·分钟。过滤器消耗的 CPU 时间约为其 Python 计算量（13347 秒，折合 222 核·分钟）的 2.1 到 2.3 倍，多出的部分是逐行调用和子进程执行方式的开销（这是根据两组数字的比较得出的推断）。
- 结论：在验收规模下，这一段的瓶颈是四个 Python 过滤器，而不是 mapper。现有优化点只作用于 mapper，所以端到端收益很小。要在这条管线上取得收益，需要降低过滤器自身的开销，或者提高过滤器的并行度；过滤器进程池的尝试（每个池 42 个进程）因为并行度低于验收配置的 168 而变慢。

**按验收配置运行（10 万行数据）。** 配置取自验收文档（`baselines/v1/cases/kunpeng950/BM-TXT-02.md`）：`cross_arch` 档，168 核，168 个分区，调优参数与文档相同（MinHash 归组在本地子进程执行，四个过滤器都按分区起子进程，线程数为 168）。任务文件没有改动。下表是 204 上各次运行的平均值。

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 签名 | LSH 分桶 | 连通分量传播 | 切分与写出 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 不启用加速（`UDFJIT_MODE=off`） | 2 | 192.0 秒 | 173.5 秒 | 0.6 秒 | 4.0 秒 | 1.6 秒 | 4.9 秒 |
| 全部启用（第 4 节的配置） | 3 | 78.4 秒 | 60.4 秒 | 0.6 秒 | 4.0 秒 | 1.7 秒 | 4.9 秒 |

- 全部启用后整体快 2.45 倍，收益来自清洗和过滤这一段（173.5 秒降到 60.4 秒）。五次运行的输出逐行相同，都是 99879 行。
- 这组运行与验收文档有以下几项不同，都是 204 的条件限制造成的：
  - 数据是 FineWeb-Edu 的前 10 万行。验收文档使用 1000 万行。1000 万行的输入已经在 204 上用仓库的建表脚本生成（`scripts/data/primary7_datasets.py build text --scale`，文本摘要值与验收文档相同），但 1000 万行的运行在 204 上因空闲内存不足没有完成，见下一项。
  - 内存数值调小了。验收文档要求 1344 GiB 内存和 600 GiB 对象存储，204 整机只有 753 GiB。运行时档位配置里的 `total_gb` 设为 40、`object_store_gb` 设为 20，容器内存上限设为 45 GiB。按验收文档第 9 节的记录，1000 万行的正式运行期间整机已用内存增加了约 120 GiB；204 当前的空闲内存约 54 GiB。把容器上限设为 40 GiB 试跑 1000 万行时，Ray 在读取数据阶段就因内存不足终止了任务。
  - 硬件规格与验收机器相同（ARM 架构，2 路 × 96 核 × 2 线程，4 个 NUMA 节点）。容器里的 Python 是 3.14，验收文档是 3.11.18。
  - 管线代码取自远端 master 分支。验收文档记录的提交 `c2fbd71` 不在公开的远端仓库里。
- 10 万行数据分成 168 个分区后，每个分区只有约 600 行。清洗阶段的时间主要花在每个分区固定要付出的开销上，所以在 168 个分区上比在 42 个分区上更慢（173.5 秒对 45.6 秒）。在 1000 万行数据上，各阶段的占比会不同，这组数据不能直接换算。

**按 42 核适配版运行（调优参数中的线程数也按 42 核适配）。**

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 归组 |
| --- | --- | --- | --- | --- |
| 不启用加速（`UDFJIT_MODE=off`） | 1 | 58.5 秒 | 45.6 秒 | 1.1 秒 |
| 全部启用（第 4 节的配置） | 3 | 50.7 秒 | 37.9 秒 | 1.1 秒 |

- 全部启用后整体快 1.15 倍，收益来自清洗和过滤这一段（45.6 秒降到 37.9 秒）。四次运行的输出逐行相同。
- 并查集归组在这种配置下不起作用：管线自己的本地归组开关（`VOLC_DEDUP_NATIVE_PROPAGATION=1`）优先，管线不会调用被替换的函数。

**不带调优参数运行。** 下面这组数据来自没有带调优参数的启动方式，列在这里作为对照。这时 MinHash 归组在 Ray 集群上执行，只有语言识别和困惑度两个过滤器按分区起子进程。

| 配置 | 运行次数 | 总耗时 | 清洗和过滤 | MinHash 归组 |
| --- | --- | --- | --- | --- |
| 不启用加速（`UDFJIT_MODE=off`） | 3 | 405.6 秒 | 60.0 秒 | 325.6 秒 |
| 全部启用，但不打开过滤器进程池 | 3 | 77.0 秒 | 64.5 秒 | 0.6 秒 |
| 全部启用（第 4 节的配置） | 3 | 45.6 秒 | 33.2 秒 | 0.6 秒 |

- 全部启用时整体快 8.9 倍，其中大部分来自 MinHash 归组从 325.6 秒降到 0.6 秒。这部分收益在验收基线的配置下并不存在，因为验收基线本来就不在 Ray 集群上做归组。
- 如果不打开过滤器进程池，清洗和过滤这一段不会变快（60.0 秒变成 64.5 秒）：原生表达式替换只缩短了 mapper 阶段，而这一段的大部分时间花在语言识别和困惑度两个过滤器上，它们每个分区都要启动一个新进程并重新加载模型。
- 全部启用时生效的替换计划共 6 个：去 HTML、去链接、去版权、标点规范化、空白规范化和长度过滤。执行计划第一个阶段里的 Python mapper 阶段从 7 个减到 2 个，剩下的是去邮箱和 Unicode 修复。
- 五次运行（不启用 2 次、全部启用 3 次）的输出逐行相同，都是 99879 行。
- 本文第 5 节和第 7 节的命令已经在 204 上按文档执行过一遍，输出与文中描述一致。

**ADS 视频 dataloader 的计时窗口（B2 路线），2026-12-27 在 204 上的交替对比。** 环境是 Python 3.11.18、Daft 0.7.2、Ray 2.48.0、PyAV 17.1.0，64 个 Ray 处理器，s0 档关键帧的 `r1` 请求复制 8 份（296 个 batch、5328 个目标帧）放在一个窗口里，三种配置交替运行 3 轮：基线（`UDFJIT_MODE` 未设置）的窗口墙钟是 43.9、40.7、36.3 秒，只开 `UDFJIT_VIDEO_COLLECT_VIEWS=1` 是 35.7、36.9、37.4 秒，开 `UDFJIT_VIDEO_FUSE_DECODE_TENSOR=1` 是 21.7、20.7、22.8 秒（平均 40.3 秒对 21.7 秒，1.85 倍）。592 个 batch 的规模各运行 1 次：基线 89.1 秒，融合后 29.1 秒（3.06 倍）。每次运行管线自带的检查全部通过，目标帧的 sha256 与基线逐个一致。引擎路线与 B1 路线没有实测，详见 `docs/design/2026-12-27-video-fused-decode-tensor.md` 第 6 节。

## 9. 注意事项

- 42 核适配版不是正式档的原始数值。168 核的配置在 204 上会因为宿主机内存不足而无法完成，所以没有 168 核的数据。
- 结果文件里标记归组方式的字段 `propagation_backend`：不启用本地归组时，管线代码会把它固定写成 `current_runner`，不能用它判断是否使用了并查集，应查看 `union_find_` 开头的字段。启用本地归组（验收配置）并使用并查集时，这个字段的值是 `union_find`。
- 归组时整张桶表会读进主进程的内存，大小随“文档数 × 段数”增长。10 万篇文档时约 19 MB。
- 过滤器进程池应当与原生表达式替换一起使用。过滤器进程池的进程数和 mapper 进程池的进程数相加不能超过 CPU 数，否则作业会报 `UDF actors failed to start within 120 seconds`。打开全部原生表达式替换后，这条管线在 42 核上一共使用 30 个进程；如果关闭原生表达式替换，需要把 `UDFJIT_FILTER_ACTOR_POOL_SIZE` 设为 1 才能运行，但清洗和过滤会变成约 101 秒，比不开还慢。
- 过滤器进程池只在“mapper 进程池位于过滤器之前”的管线上验证过。进程池的进程数要接近分区数才有收益：验收规模下每池 42 个进程比不用进程池更慢，每池 168 个进程才能缩短清洗和过滤的时间（见第 8 节）。
- 204 开机时预留了 376 GiB 的大页内存，普通程序不能使用。在 204 上按验收规模运行时，需要临时调小 `vm.nr_hugepages` 才有足够的内存；运行结束后应调回原值 192512。2026-12-18 的那次运行结束后，只调回到 186481（相差 6031 个页，约 12 GiB），原因是当时空闲内存不足；启动配置没有改动，机器重启后会恢复为 192512。
- Lance 并行写出让每个微分区变成多个较小的文件（1000 万行、8 个写出进程时是 1352 个文件，不启用时是 169 个）。输出的行集合不变。因为它改变输出文件的数量，在成员决定之前不列为推荐配置，最终配置使用串行写出。另外，Lance 写出的数据文件本身每次都不同：同一张含字符串列的表连续写两次，得到的文件大小和内容都不相同，原版管线重复运行也是如此。能够逐次保持不变的是输出的结构：文件数量、每个文件包含的行、表结构和版本号。详见 `docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md` 第 10 节。容器的共享内存上限需要容纳同时在途的片。
- 输出的行顺序每次运行都可能不同，关闭捕获层时也是如此，因为 Daft 按微分区到达的先后顺序写出。比较输出是否一致时，应当比较行的集合和每个文件包含的行，不要比较行的先后顺序。
- 清洗和过滤一段：进程池任务的最少在途分配（`UDFJIT_ACTOR_POOL_DISPATCH=least-loaded`）解决了过滤器进程池里任务分配不均的问题，这一段从约 414 秒降到约 268 秒。剩下的时间里约 205 秒是清洗的 mapper 链，mapper 进程池的进程数由验收配置决定，在不修改管线的前提下没有进一步的办法。见 `docs/design/2026-12-21-least-loaded-actor-pool-dispatch.md`。
- 软件版本：2026-12-21 起的 1000 万行数据在与验收规格一致的软件版本下测得。这个环境是 204 上单独建立的虚拟环境，有 3 个与文本管线无关的包因为基础镜像缺少系统库而无法导入，见 `docs/design/2026-12-21-acceptance-aligned-environment.md` 第 1.3 节。
- 这里的耗时数据只对应 204 这一台机器。10 万行的数据对应 42 核适配版；1000 万行的数据对应 168 核的验收配置。数据量或配置不同时，需要重新测量。
- 与验收文档仍然不同的地方（2026-12-21）：
  - 内存数值：验收文档是 1344 GiB 内存、600 GiB 对象存储，204 整机只有 753 GiB，运行时用 340 GiB 和 250 GiB。
  - 管线代码：远端 master 分支的 `8bd1ac5fe410`，验收文档记录的 `c2fbd71` 不在公开仓库里。
  - 204 是共享机器，运行期间有其他任务。每次运行前的 1 分钟平均负载见 Multica DON-105 的最终回复。
  - 软件版本已经与验收文档一致。环境由 pip 而不是 conda 建立，没有列入锁定文件的依赖包可能与验收环境不同。
