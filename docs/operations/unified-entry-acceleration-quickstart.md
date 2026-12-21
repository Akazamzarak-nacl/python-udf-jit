# 从管线代码仓到启用加速：分步操作手册

这份手册给第一次接手的同事使用。手头只有管线代码仓库 volc_operator_sim 时，照着下面的步骤做一遍，就能把
FineWeb-Edu 文本去重管线跑起来，打开 python-udf-jit 提供的加速，并确认每一项加速确实生效。

每一项加速的含义、开关的完整列表和历次测得的耗时，见《统一入口管线加速使能说明》
（`unified-entry-acceleration-enablement.md`）。那份说明假定镜像、数据和模型都已经准备好；准备这些的步骤只写在
本手册里。

手册里的命令在一台鲲鹏服务器上从头执行过一遍（2026-12-21，204 服务器），执行结果记在第 12 节。

## 1. 先认识几样东西

- **管线仓库**：volc_operator_sim。里面有管线的代码、任务文件和运行脚本。本手册不修改它的任何代码。
- **统一入口**：启动管线的命令 `scripts/pipelines/run_primary_pipeline.py`。平时就用它启动。
- **python-udf-jit**：另一个代码仓库。把它放进运行环境，再设置几个环境变量（下文叫“加速开关”），管线里的部分
  Python 计算就会换成更快的做法。不设置开关时，它不做任何事。
- **验收配置**：验收文档规定的运行条件，本手册从头到尾按它运行。它包括：`cross_arch` 档（168 个物理核、168 个
  分区）、一组调优参数、前 1000 万行 FineWeb-Edu 数据。
- **数据根目录**：一个目录，记作数据根。输入数据集放在它的 `fixtures/primary7/` 下，管线把输出写到它的
  `fixtures/primary7_out/` 下。容器通过环境变量 `VOLC_DE_BENCH_ROOT` 知道它的位置。

## 2. 需要准备的东西

| 项目 | 要求 | 说明 |
| --- | --- | --- |
| 机器 | ARM 架构（aarch64），能运行 Docker | 手册在 openEuler 24.03 LTS-SP3 的宿主机上执行过 |
| 处理器和内存 | 验收配置要求 168 个物理核，另外留出 1344 GiB 内存和 64 GiB 余量，`/dev/shm` 不少于 750 GiB | 不满足时按第 7 步调整 |
| 宿主机软件 | Docker、git、curl | |
| 网络 | 能访问 PyPI（或它的镜像）、PyTorch 的 CPU 软件源、Python 3.11.18 的下载地址（GitHub 或它的镜像）、HuggingFace 镜像站 hf-mirror.com、fastText 和 KenLM 的模型地址、NLTK 分句模型的下载地址（GitHub 或它的镜像） | 只在准备环境和数据时需要，运行管线时不需要联网 |
| 管线仓库 | volc_operator_sim，提交 `8bd1ac5fe410` | 第 3 步取得 |
| python-udf-jit | 分支 `feat/batch-udf-native-expression-and-minhash-union-find` | 第 3 步取得 |
| 输入数据 | FineWeb-Edu 数据集。试运行用前 10 万行（1 个分片文件，约 2.1 GB）；验收规模用前 1000 万行（14 个分片文件，约 31 GB） | 第 6 步下载 |
| 模型 | 语言识别和困惑度两个过滤器使用的模型文件，以及分句模型 | 第 5 步下载，约 4.3 GB |
| 磁盘 | 按验收规模运行时，数据根下原始数据、输入数据集和输出合计约 120 GB | |

下面用环境变量 `$WORK` 表示放这些东西的目录，例如：

```bash
export WORK=/home/<用户名>/volc
mkdir -p $WORK
```

## 3. 取得两份代码

```bash
cd $WORK
git clone <管线仓库地址> volc_operator_sim
git -C volc_operator_sim checkout 8bd1ac5fe410
git clone -b feat/batch-udf-native-expression-and-minhash-union-find \
  https://github.com/Akazamzarak-nacl/python-udf-jit.git
```

`<管线仓库地址>` 填管线仓库的 Git 地址。此前各轮实验使用的是 `https://gitcode.com/XuanYuL5/volc_operator_sim.git`。

检查：

```bash
ls $WORK/volc_operator_sim/scripts/pipelines/run_primary_pipeline.py
ls $WORK/python-udf-jit/docker/volc-acceptance/
git -C $WORK/python-udf-jit log --oneline -1
```

第一条应输出一个文件路径。第二条应列出 `Dockerfile`、`build.sh` 和 `requirements.txt` 三个文件。第三条显示的
提交不应早于 `b4dd5f3`。

`volc_operator_sim` 保持原样，不要在它里面改任何文件。后面需要调整运行档位时，用的是它的一个副本（第 7 步）。

## 4. 构建运行环境的镜像

镜像里是管线运行需要的全部软件，版本与验收文档一致：Python 3.11.18、Daft 0.7.2、Ray 2.48.0、pylance 8.0.1、
PyArrow 22.0.0、numpy 1.26.4、py-data-juicer 1.5.2 等。构建过程需要联网，在一台服务器上做过一次之后，可以用
`docker save` 和 `docker load` 把镜像复制到其他服务器。

```bash
cd $WORK/python-udf-jit
PBS_URL=https://gh-proxy.com/https://github.com/astral-sh/python-build-standalone/releases/download/20261215/cpython-3.11.18+20261215-aarch64-unknown-linux-gnu-install_only.tar.gz \
PIP_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple \
DOCKER_NETWORK=host \
bash docker/volc-acceptance/build.sh python-udf-jit-volc:acc311
```

三个环境变量都可以按网络情况取舍：

- `PBS_URL`：Python 3.11.18 的下载地址。默认是 GitHub 的发布页；从 GitHub 下载很慢时，换成上面的镜像地址。
  构建过程会核对文件的 SHA-256，与 GitHub 发布页给出的值不一致时构建会停止。
- `PIP_INDEX`：Python 软件包的下载源。默认是 PyPI 官方源；国内用清华镜像更快。
- `DOCKER_NETWORK=host`：让构建容器直接使用宿主机的网络。宿主机上 Docker 的默认网络不能联网时必须加上
  （204 就是这样），否则可以省略。

构建成功时，最后一行是各软件的版本，应当是：

```text
python 3.11.18 daft 0.7.2 ray 2.48.0 pylance 8.0.1 pyarrow 22.0.0 numpy 1.26.4
```

在 204 上，这个镜像最后一次构建时复用了前两次构建留下的中间结果，用时约 5 分钟；镜像大小 3.9 GB。从头构建要
多花一些时间下载和安装软件包，时间取决于网络。构建过程中会在容器里编译 fasttext 和 kenlm 两个软件包，它们在这个
平台上没有现成的二进制包。

镜像里各个软件的版本和来源，见 `docs/design/2026-12-21-acceptance-aligned-environment.md`。

## 5. 下载模型

管线里有两个过滤器要调用模型：语言识别使用 fastText 的 `lid.176.bin`，困惑度使用 KenLM 的 `en.arpa.bin` 和
`en.sp.model`。分句要使用 NLTK 的 punkt 模型。把它们放到一个目录里，运行时挂载为容器里的 `/models`。

```bash
mkdir -p $WORK/models && cd $WORK/models
curl -fL --retry 5 -O https://dl.fbaipublicfiles.com/fasttext/supervised-models/lid.176.bin
curl -fkL --retry 5 -O https://dail-wlcb.oss-cn-wulanchabu.aliyuncs.com/data_juicer/models/en.sp.model
curl -fkL --retry 5 -O https://dail-wlcb.oss-cn-wulanchabu.aliyuncs.com/data_juicer/models/en.arpa.bin
```

后两个文件另有备用地址：把命令里的地址换成 `https://hf-mirror.com/edugp/kenlm/resolve/main/wikipedia/`，再加上
文件名。

检查：

```bash
ls -l $WORK/models
```

三个文件的大小应当是：`lid.176.bin` 131266198 字节，`en.sp.model` 931348 字节，`en.arpa.bin` 4444690658 字节。
`en.arpa.bin` 最大，约 4.1 GB，下载需要的时间最长。

分句模型 punkt 是 NLTK 软件包的数据文件。NLTK 自带的下载功能从 GitHub 取文件，在访问 GitHub 很慢的网络里会
长时间没有进展，所以这里直接下载两个压缩文件并解开，放到模型目录下的 `nltk_data/tokenizers/`：

```bash
docker run --rm -i --network host -v $WORK/models:/models \
  python-udf-jit-volc:acc311 python - <<'PY'
import os
import urllib.request
import zipfile

# 访问 GitHub 不慢时，把地址换成 https://raw.githubusercontent.com/nltk/nltk_data/gh-pages/packages/tokenizers/
base = "https://gh-proxy.com/https://raw.githubusercontent.com/nltk/nltk_data/gh-pages/packages/tokenizers/"
target = "/models/nltk_data/tokenizers"
os.makedirs(target, exist_ok=True)
for name in ("punkt", "punkt_tab"):
    path = os.path.join(target, name + ".zip")
    urllib.request.urlretrieve(base + name + ".zip", path)
    with zipfile.ZipFile(path) as archive:
        archive.extractall(target)
    print(name, os.path.getsize(path))
PY
```

应输出 `punkt 13905355` 和 `punkt_tab 4319076`。

最后在断网的容器里加载这些模型，并用管线的两个过滤函数处理一句话。下面的命令用 `-i` 把脚本传给容器里的 Python：

```bash
docker run --rm -i --network none \
  -v $WORK/models:/models:ro -v $WORK/volc_operator_sim:/opt/volc_operator_sim:ro \
  -w /opt/volc_operator_sim \
  -e DATA_JUICER_MODELS_CACHE=/models -e NLTK_DATA=/models/nltk_data -e PYTHONPATH=/opt/volc_operator_sim \
  python-udf-jit-volc:acc311 python - <<'PY'
from data_juicer.utils.model_utils import prepare_model, get_model
from ops.datajuicer_official_text_ops import dj_official_language_id_score, dj_official_perplexity

sentence = "FineWeb-Edu is a collection of high-quality educational web pages."
fasttext = prepare_model(model_type="fasttext")
assert get_model(fasttext) is not None
prepare_model(model_type="sentencepiece", lang="en")
kenlm = prepare_model(model_type="kenlm", lang="en")
assert get_model(kenlm) is not None
prepare_model(model_type="nltk", lang="en")
print("语言识别过滤:", dj_official_language_id_score(sentence, lang="en", min_score=0.1))
print("困惑度过滤:", dj_official_perplexity(sentence, max_ppl=1000000))
PY
```

最后两行应当是：

```text
语言识别过滤: True
困惑度过滤: True
```

两行之前可能有一段以 `[nltk_data] Error loading punkt` 开头的提示。这是 Data-Juicer 在断网的容器里尝试联网下载
分句模型失败后，改用本地文件的正常过程，不影响结果。

## 6. 下载并制作输入数据

管线读取的是一个 Lance 格式的数据集（Lance 是一种按列存储的文件格式）。仓库里的脚本
`scripts/data/primary7_datasets.py` 负责从 HuggingFace 下载 FineWeb-Edu 的原始分片，再制作成这个数据集。
HuggingFace 的数据统一经镜像站 hf-mirror.com 下载。

数据根放在 `$WORK/data`。

### 6.1 试运行的数据：前 10 万行

```bash
mkdir -p $WORK/data
docker run --rm --network host \
  -v $WORK/data:/data -v $WORK/volc_operator_sim:/opt/volc_operator_sim:ro -w /opt/volc_operator_sim \
  -e HF_ENDPOINT=https://hf-mirror.com -e VOLC_DE_BENCH_ROOT=/data \
  python-udf-jit-volc:acc311 \
  python scripts/data/primary7_datasets.py download text --only sample/10BT/000_00000.parquet
```

这一步下载一个 284 MB 的分片。然后制作数据集：

```bash
docker run --rm --network none \
  -v $WORK/data:/data -v $WORK/volc_operator_sim:/opt/volc_operator_sim:ro -w /opt/volc_operator_sim \
  -e VOLC_DE_BENCH_ROOT=/data \
  python-udf-jit-volc:acc311 \
  python scripts/data/primary7_datasets.py build text --limit 100000 --only sample/10BT/000_00000.parquet
```

命令最后输出一个 JSON，其中应当有：

```json
 "rows": 100000,
 "text_sha256": "c4ca7cea74695039b5ab03f253fd99ea73bd8a429150eadfc35d916839bab7cd"
```

`text_sha256` 是全部文本的摘要。它等于上面的值，说明得到的输入数据集与验收使用的前 10 万行逐字相同。

### 6.2 验收规模的数据：前 1000 万行

```bash
docker run --rm --network host \
  -v $WORK/data:/data -v $WORK/volc_operator_sim:/opt/volc_operator_sim:ro -w /opt/volc_operator_sim \
  -e HF_ENDPOINT=https://hf-mirror.com -e VOLC_DE_BENCH_ROOT=/data \
  python-udf-jit-volc:acc311 \
  python scripts/data/primary7_datasets.py download text \
    --only "sample/100BT/000_0000?.parquet" --only "sample/100BT/001_0000[0-3].parquet"
```

这一步下载 14 个分片，约 31 GB。制作数据集时加上 `--scale`，表示按仓库配置里规定的验收规模（前 1000 万行）制作：

```bash
docker run --rm --network none \
  -v $WORK/data:/data -v $WORK/volc_operator_sim:/opt/volc_operator_sim:ro -w /opt/volc_operator_sim \
  -e VOLC_DE_BENCH_ROOT=/data \
  python-udf-jit-volc:acc311 \
  python scripts/data/primary7_datasets.py build text --scale
```

输出里应当有 `"rows": 10000000`，`text_sha256` 的值是
`12124a55661ab898737623af6e05c2284fb355cb31b18eff4e86497cb53e2ff6`。这是此前各轮验收规模实验使用的数据集的摘要。

两种规模的数据集都叫 `fixtures/primary7/text_fineweb_edu.lance`，放在同一个数据根下时后制作的会覆盖先制作的。
要两种都保留，把它们分别放进两个数据根（例如 `$WORK/data_100k` 和 `$WORK/data_10m`），运行时挂载其中一个。

制作 1000 万行的数据集需要读入全部 14 个分片，留出约 70 GB 空间存放制作好的数据集。制作完成后，`raw` 目录下的
原始分片不再需要，可以删除。

## 7. 按机器条件核对运行档位

管线启动时会检查机器是否满足 `cross_arch` 档的要求，不满足时直接报错退出，不会自动降低要求。检查的三项是：

| 检查项 | 要求 | 怎么看本机的数值 |
| --- | --- | --- |
| 物理核数 | 不少于 168 | `lscpu` 里 `Core(s) per socket` 与 `Socket(s)` 的乘积 |
| 内存 | 可用内存减去 1344 GiB 后，仍不少于 64 GiB。大页内存不算可用内存 | `free -g` 的 `total` 减去 `/proc/meminfo` 里 `HugePages_Total` 乘以 2 |
| `/dev/shm` | 不少于 750 GiB（对象存储 600 GiB 占它的 80%） | 容器的 `--shm-size` |

机器满足要求时，不需要改任何文件，容器的两个参数换成 `--shm-size=760g --memory=1408g`（后一个是 1344 加 64），其余照
第 9 步。这两个数值是按上表的检查项推算的，手册没有在满足验收配置内存要求的机器上执行过。

机器不满足时，把档位里的内存数值调小，其余参数不变。204 是这样做的：建一个管线仓库的副本，只改副本里的
`configs/ray_profile.json`，启动时用副本。两份数值是 `total_gb`（内存加对象存储）和 `object_store_gb`（对象存储），
204 上分别是 340 和 250。

```bash
cd $WORK
cp -r volc_operator_sim volc_operator_sim_run
python3 - <<'PY'
import json
import os

path = os.path.join(os.environ["WORK"], "volc_operator_sim_run/configs/ray_profile.json")
config = json.load(open(path, encoding="utf-8"))
config["profiles"]["cross_arch"]["total_gb"] = 340          # 按本机修改
config["profiles"]["cross_arch"]["object_store_gb"] = 250   # 按本机修改，不超过 /dev/shm 的 80%
with open(path, "w", encoding="utf-8") as handle:
    json.dump(config, handle, ensure_ascii=False, indent=2)
PY
```

检查改动是否生效：

```bash
python3 -c "import json, os; c = json.load(open(os.path.join(os.environ['WORK'], 'volc_operator_sim_run/configs/ray_profile.json')))['profiles']['cross_arch']; print(c['ray_cpus'], c['total_gb'], c['object_store_gb'])"
```

应输出 `168 340 250`。

两个数值怎么定：对象存储是 `/dev/shm` 大小的 80% 以内；`total_gb` 不超过“可用内存减 64”，并留出余量。随后容器的
`--memory` 取 `total_gb`，`--shm-size` 比 `object_store_gb` 略大。204 上是 `--memory=340g --shm-size=350g`。

调小内存数值之后，测得的耗时不能直接与验收文档的数值相比，汇报时要写明。

物理核数不足 168 的机器不适用于验收配置。只想确认加速能否生效时，可以把 `configs/ray_profile.json` 里
`cross_arch` 档的 `ray_cpus`，以及它下面 `parallelism` 里的 `ad_partitions`、`udf_actors_total`，改成实际的物理核数，
并把第 9 步调优文件里的三个线程数也改成实际核数；加速开关里过滤器进程池的进程数同样改成实际核数。

## 8. 把宿主机的 CPU 信息交给容器

管线启动时运行 `lscpu`，读取物理核数和插槽数。在有些服务器上，容器里的 `lscpu` 输出的字段名与宿主机不同
（打印 `Core(s) per cluster` 而不是 `Core(s) per socket`，插槽数显示为 `-`），管线会因此报错。204 就是这种情况。

先检查是否遇到这个问题：

```bash
docker run --rm --network none python-udf-jit-volc:acc311 lscpu | grep -E "^Core\(s\) per|^Socket\(s\)"
lscpu | grep -E "^Core\(s\) per|^Socket\(s\)"
```

两条命令的输出相同时，跳过这一步。输出不同时，把宿主机 `lscpu` 的结果保存成文件，再做一个始终输出这个文件的
`lscpu` 脚本，启动时挂载进容器：

```bash
lscpu > $WORK/host_lscpu.txt
printf '#!/bin/sh\nif [ $# -eq 0 ]; then exec cat /opt/host-lscpu.txt; fi\nexec /usr/bin/lscpu "$@"\n' > $WORK/lscpu
chmod +x $WORK/lscpu
```

第 9 步的启动命令里，`host_lscpu.txt` 和 `lscpu` 两个挂载就是为这一步准备的。不需要时删掉这两行。

## 9. 启动管线

### 9.1 保存验收文档的调优参数

验收文档启动时通过 `--tuning` 传入一组调优参数。把它们保存成文件：

```bash
cat > $WORK/tuning.json <<'EOF'
{"profile": {"into_partitions": 168}, "env": {"VOLC_DEDUP_NATIVE_PROPAGATION": 1, "VOLC_DEDUP_NATIVE_THREADS": 168, "RAYON_NUM_THREADS": 168, "TOKIO_WORKER_THREADS": 168, "VOLC_PROCESS_UDF_OPS": "language_id_score_filter,perplexity_filter,download_file_mapper,image_shape_filter,image_aspect_ratio_filter,image_size_filter,image_blur_mapper,image_deduplicator,image_clip_vectorize_mapper,text_length_filter,alphanumeric_filter"}}
EOF
```

### 9.2 启动命令

下面是一次完整的启动命令，加速全部打开。除标有“按本机修改”的几行外，其余照抄。

```bash
docker run --rm --network none \
  --cpuset-cpus 0-383 --cpuset-mems 0-3 \
  --shm-size=350g --memory=340g \
  --entrypoint bash \
  -v $WORK/volc_operator_sim_run:/work/pipeline \
  -v $WORK/python-udf-jit:/opt/udfjit:ro \
  -v $WORK/data:/work/data \
  -v $WORK/models:/models:ro \
  -v $WORK/host_lscpu.txt:/opt/host-lscpu.txt:ro \
  -v $WORK/lscpu:/usr/local/bin/lscpu:ro \
  -v $WORK/tuning.json:/work/tuning.json:ro \
  -w /work/pipeline \
  -e PYTHONPATH=/opt/udfjit/src:/work/pipeline \
  -e VOLC_DE_BENCH_ROOT=/work/data \
  -e DATA_JUICER_MODELS_CACHE=/models -e NLTK_DATA=/models/nltk_data \
  -e PYTHONHASHSEED=0 \
  -e UDFJIT_MODE=auto \
  -e UDFJIT_COLUMNAR=1 \
  -e UDFJIT_MANIFEST_PATH=/opt/udfjit/config/scalar-piercing-manifest.json \
  -e UDFJIT_FINEWEB_LINKS_LOWERING=1 -e UDFJIT_FINEWEB_COPYRIGHT_LOWERING=1 \
  -e UDFJIT_JOIN_TRANSLATE_LOWERING=1 -e UDFJIT_FINEWEB_LANGUAGE_ID_LOWERING=1 \
  -e UDFJIT_ALPHANUMERIC_RATIO_LOWERING=1 -e UDFJIT_EMAIL_LOWERING=1 \
  -e UDFJIT_MINHASH_UNION_FIND=1 \
  -e UDFJIT_FILTER_ACTOR_POOL=1 -e UDFJIT_FILTER_ACTOR_POOL_SIZE=168 -e UDFJIT_FILTER_ACTOR_POOL_CPUS=0.375 \
  -e UDFJIT_ACTOR_POOL_DISPATCH=least-loaded \
  -e UDFJIT_DIAGNOSTICS=off -e PYTHONJITUDFDIAGNOSTICS=0 \
  -e UDFJIT_COLUMNAR_DIAGNOSTIC_DIR=/work/data/diag \
  python-udf-jit-volc:acc311 -lc \
  "python scripts/pipelines/run_primary_pipeline.py text --profile cross_arch \
     --tuning /work/tuning.json --out-dir /work/data/out"
```

各部分的含义：

- `--cpuset-cpus 0-383 --cpuset-mems 0-3`（按本机修改）：容器可以使用的处理器编号和内存节点。204 有 4 个内存节点、
  每个节点 96 个物理核，共 384 个逻辑核。填本机全部逻辑核和全部内存节点。
- `--shm-size=350g --memory=340g`（按本机修改）：见第 7 步。
- 挂载：管线仓库的副本（第 7 步）、python-udf-jit 的代码、数据根、模型目录、宿主机的 CPU 信息（第 8 步）、调优参数文件。
  python-udf-jit、模型和调优参数文件都以只读方式挂载。
- `PYTHONPATH`：让 Python 能找到 python-udf-jit 和管线仓库的代码。
- `VOLC_DE_BENCH_ROOT`、`DATA_JUICER_MODELS_CACHE`、`NLTK_DATA`：数据根和模型目录在容器里的位置。
- `UDFJIT_` 开头的变量：加速开关，含义如下表。去掉它们，或者把 `UDFJIT_MODE` 设为 `off`，就是不启用加速的运行。
- 最后一行：以登录 shell（`-lc`）启动容器里的命令，通过统一入口运行文本管线，使用 `cross_arch` 档，结果写到
  数据根下的 `out` 目录。

| 加速开关 | 取值 | 对应的加速 |
| --- | --- | --- |
| `UDFJIT_MODE`、`UDFJIT_COLUMNAR`、`UDFJIT_MANIFEST_PATH` | `auto`、`1`、清单文件的路径 | 总开关，以及启用原生表达式替换 |
| `UDFJIT_FINEWEB_LINKS_LOWERING` 等 6 个 `*_LOWERING` | `1` | 允许替换各自的步骤。加上打开 `UDFJIT_COLUMNAR` 后默认生效的 3 项，合计 8 项原生表达式替换 |
| `UDFJIT_FILTER_ACTOR_POOL`、`UDFJIT_FILTER_ACTOR_POOL_SIZE`、`UDFJIT_FILTER_ACTOR_POOL_CPUS` | `1`、`168`、`0.375` | 过滤器进程池：两个过滤器各用 168 个常驻进程，每个进程按 0.375 个处理器调度 |
| `UDFJIT_MINHASH_UNION_FIND` | `1` | MinHash 去重的并查集归组 |
| `UDFJIT_ACTOR_POOL_DISPATCH` | `least-loaded` | 进程池任务的最少在途分配 |
| `UDFJIT_DIAGNOSTICS`、`PYTHONJITUDFDIAGNOSTICS` | `off`、`0` | 关闭深度诊断。测量耗时时保持关闭 |
| `UDFJIT_COLUMNAR_DIAGNOSTIC_DIR` | 一个可写的目录 | 把各项加速的计数写到这个目录，第 10 步用它确认生效 |

Lance 并行写出（`UDFJIT_LANCE_SINK_WORKERS`）没有列在表里：它会让输出文件的个数与原版不同，暂不推荐，原因见使能说明
第 9 节。

### 9.3 作为对照：不启用加速的运行

要测量加速带来的收益，用同一条命令再运行一次，只做一处改动：把所有 `UDFJIT_` 开头的 `-e` 参数删掉。其余部分，
包括数据、档位和调优参数，都保持相同。两种运行交替进行，各跑几次，再比较平均耗时。

## 10. 确认每一项加速已生效

运行结束后，结果在 `$WORK/data/out/artifacts/` 下的一个 JSON 文件里，各项加速的计数在 `$WORK/data/diag/` 下。
下面的命令在宿主机上执行。

### 10.1 原生表达式替换

```bash
python3 - <<'PY'
import glob, json, os
counters = {}
for path in glob.glob(os.path.join(os.environ["WORK"], "data/diag/*.json")):
    for key, value in json.load(open(path))["counters"].items():
        counters[key] = counters.get(key, 0) + value
print({key.replace("native_expression_", ""): value for key, value in sorted(counters.items()) if key.endswith("_plans")})
print("守卫检查:", counters.get("native_expression_guard_checks"), "回退重建:", counters.get("native_expression_fallback_rebuilds"))
PY
```

以 `_plans` 结尾的字段是各类替换计划的数量。全部打开时，替换计划合计 8 个（`regex_plans` 4，`alphanumeric_ratio_plans`、
`join_translate_plans`、`length_plans`、`translation_plans` 各 1），守卫检查 8 次，回退重建 0 次。另外两个计数
`language_id_plans` 和 `whitespace_plans` 在这条管线上是 0。

### 10.2 过滤器进程池

在上面脚本输出的计数里，`filter_actor_pool_udfs` 应为 2，表示语言识别和困惑度两个过滤器在进程池里运行。

### 10.3 并查集归组

```bash
python3 - <<'PY'
import glob, json, os
report = json.load(open(glob.glob(os.path.join(os.environ["WORK"], "data/out/artifacts/*.json"))[0]))
barrier = report["metrics"]["eager_barriers"][0]
print("归组方式:", barrier["propagation_backend"], " 归组耗时(秒):", round(barrier["component_propagation_s"], 1))
PY
```

`归组方式` 应为 `union_find`。没有生效时是 `native_subprocess`，1000 万行时归组耗时约 120 秒；生效后约 46 秒。

### 10.4 进程池任务的最少在途分配

```bash
python3 - <<'PY'
import glob, json, os
routed = kept = 0
for path in glob.glob(os.path.join(os.environ["WORK"], "data/diag/actor-dispatch-*.json")):
    body = json.load(open(path))
    routed += body["routed"]
    kept += body["kept"]
print("经注册 actor 分配的任务:", routed, " 按 Daft 原来的方式分配的任务:", kept)
PY
```

输入是前 1000 万行时，前一个数应为 673；输入是前 10 万行时是 672。后一个数应为 0。

### 10.5 过滤器调用的是真实模型

```bash
python3 - <<'PY'
import glob, json, os
report = json.load(open(glob.glob(os.path.join(os.environ["WORK"], "data/out/artifacts/*.json"))[0]))
for item in report["metrics"]["filter_execution"]:
    print(item["dj_ops"], item["impl"], "是否占位实现:", item["is_stub"])
PY
```

`language_id_score_filter` 和 `perplexity_filter` 两行应显示 `ops.datajuicer_official_text_ops` 开头的实现，
`是否占位实现` 为 False。这说明两个过滤器调用的是 fastText 和 KenLM 模型。

### 10.6 输出

同一个结果文件里，`metrics.output_rows` 是输出的行数。输入是前 1000 万行时，输出应为 9448043 行；输入是前 10 万行时
是 99879 行。输出数据集在 `$WORK/data/fixtures/primary7_out/text_fineweb_edu_minhash_lsh_out.lance`，前一种输入是
169 个数据文件，后一种是 168 个。

## 11. 关闭与回退

| 目标 | 做法 |
| --- | --- |
| 全部关闭 | 去掉所有 `UDFJIT_` 变量，或把 `UDFJIT_MODE` 设为 `off` |
| 只关闭并查集归组 | 去掉 `UDFJIT_MINHASH_UNION_FIND`，或把它设为 `0` |
| 只关闭过滤器进程池 | 去掉 `UDFJIT_FILTER_ACTOR_POOL`，或把它设为 `0` |
| 只关闭任务的最少在途分配 | 去掉 `UDFJIT_ACTOR_POOL_DISPATCH`，或把它设为 `off` |
| 只关闭原生表达式替换 | 把 `UDFJIT_COLUMNAR` 设为 `0` |

环境变量在进程启动时读取，修改后需要重新运行。

## 12. 这份手册验证到什么程度

2026-12-21，手册里的命令在 204 服务器上从一份干净的管线仓库开始执行了一遍，结果如下。

| 步骤 | 结果 |
| --- | --- |
| 第 4 步 构建镜像 | 构建成功，最后一行是 `python 3.11.18 daft 0.7.2 ray 2.48.0 pylance 8.0.1 pyarrow 22.0.0 numpy 1.26.4` |
| 第 5 步 下载模型 | 三个模型文件下载成功，与此前各轮实验使用的文件逐字节相同；punkt 两个压缩文件经镜像地址下载，用时 7 秒和 4 秒；断网检查的两行输出都是 True |
| 第 6.1 节 前 10 万行 | 下载并制作成功，输出行数 100000，`text_sha256` 与文中给出的值相同 |
| 第 6.2 节 前 1000 万行 | 只执行了列出 14 个分片的那条命令，结果是 14 个文件，与此前验收规模实验所用数据集的制作记录一致。这一节没有重新下载和制作，因为那 14 个分片此前已经下载并制作过，制作记录里的行数和摘要就是文中给出的值 |
| 第 7 步 调整内存数值 | 按手册把 204 的数值改成 340 和 250，检查命令输出 `168 340 250` |
| 第 8 步 CPU 信息 | 204 上容器与宿主机的 `lscpu` 输出确实不同（容器是 `Core(s) per cluster` 和 `Socket(s): -`），按手册挂载后管线正常读取到 2 路、每路 96 个物理核 |
| 第 9 步 启动 | 用前 10 万行的数据运行了两次：不启用加速 135.8 秒，启用加速 62.4 秒。两次都正常结束 |
| 第 10 步 确认生效 | 启用加速的运行里，替换计划 8 个，守卫检查 8 次，回退重建 0 次；过滤器进程池 2 个；归组方式 `union_find`；经注册 actor 分配的任务 672 个，没有回退；两个过滤器的实现不是占位实现 |

两次运行的输出都是 99879 行，各 168 个数据文件。

前 1000 万行的运行没有用这个新镜像重复测量。此前各轮 1000 万行的测量用的是另一个镜像 `python-udf-jit-volc:u13-stock-ft`
加上同样版本的 Python 3.11.18 环境，结果见使能说明第 8 节。

验证过程中改正过手册命令里的四处错误，现在的命令是改正之后的：给容器传送脚本时需要 `-i`；把命令交给容器里的
shell 时需要 `-lc`；修改内存数值的脚本改为按 `$WORK` 定位文件；punkt 改为直接下载压缩文件。

与验收文档相比，按本手册运行仍然有两处不同：管线代码取自远端 master 分支的 `8bd1ac5fe410`，验收文档记录的提交
`c2fbd71` 不在公开仓库里；内存数值是否调小取决于机器（第 7 步）。

## 13. 常见问题

**启动时提示 `No module named 'python_udf_jit'`。**
`PYTHONPATH` 里没有 python-udf-jit 的 `src` 目录，或者没有挂载它的代码。对照第 9.2 节检查这两个参数。

**Python 每次启动都打印 `Error processing line 1 of ...python-udf-jit-bootstrap.pth`。**
这个镜像的启动引导文件只在 `python_udf_jit` 可以导入时才起作用。出现这条提示说明当前没有把 python-udf-jit 放进
`PYTHONPATH`；这时管线照常运行，只是不启用加速。

**运行没有变快，诊断目录里也没有计数文件。**
加速开关没有传进容器。检查 `-e UDFJIT_MODE=auto`、`-e UDFJIT_COLUMNAR=1` 和 `-e UDFJIT_MANIFEST_PATH=...` 三项。
`UDFJIT_MANIFEST_PATH` 必须是容器里面的路径。

**启动时提示 `本机不满足 Ray 档位 cross_arch`。**
机器不满足验收配置对核数、内存或 `/dev/shm` 的要求。按第 7 步处理。

**启动时提示 `KeyError: 'Core(s) per socket'`，或者物理核数的数值不对。**
容器里的 `lscpu` 输出与宿主机不同。按第 8 步处理。

**运行一段时间后提示 `UDF actors failed to start within 120 seconds`。**
进程池里的进程总数超过了调度的处理器数。过滤器进程池的进程数乘以每个进程的处理器数，加上 mapper 进程池占用的
处理器，不能超过档位规定的核数。按第 9.2 节的取值，两个过滤器进程池合计占 126 个处理器。

**构建镜像时提示 `Unsupported compiler`，或者 `Could NOT find Eigen3`。**
这是在编译 fasttext 和 kenlm 两个软件包时出的问题。手册用的 `Dockerfile` 已经指定用 gcc 编译，并安装了编译需要的
头文件；请确认用的是 python-udf-jit 分支里当前的 `docker/volc-acceptance/Dockerfile`。

**从 GitHub 下载 Python 很慢，或者构建停在下载 Python 这一步。**
按第 4 节设置 `PBS_URL`，改用镜像地址。

## 14. 相关文档

- 《统一入口管线加速使能说明》（`unified-entry-acceleration-enablement.md`）：各项加速的原理、全部开关和耗时数据。
- `docs/design/2026-12-21-acceptance-aligned-environment.md`：运行环境里各个软件的版本和来源。
- `docs/design/2026-12-21-least-loaded-actor-pool-dispatch.md`：进程池任务的最少在途分配。
- `docs/design/2026-12-20-parallel-lance-sink-and-native-union-find.md`：并查集归组、Lance 并行写出，以及输出文件的
  核查结论。
- 管线仓库的 `docs/ops/INSTALL_DEPLOY.md`：不用容器、直接在服务器上安装管线运行环境的方法。
