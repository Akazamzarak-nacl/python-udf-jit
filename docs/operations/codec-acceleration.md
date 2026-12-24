# 视频压缩向量化（AArch64 x265 编码加速）集成说明

本文件说明已合入 `python-udf-jit` 的 AArch64 视频压缩向量化能力：在
`build_nusc_h265_rosbag.py` 调起 x265 压缩视频时，把 x265 3.5 中耗时的
AArch64 计算核心替换为 x265 4.3 的 NEON/DotProd/I8MM 内核（同参数、逐字节同输出）。
改版库的构建、安装、核对、运行和输出比对现在都在 `python-udf-jit` 内完成，
不再需要第三方 `ad-video-udf-runtime` 仓库或 wheel。

## 1. 启用与边界

- **独立开关**：`UDFJIT_CODEC_ACCEL=1`。它与 `UDFJIT_MODE` 无关：`UDFJIT_MODE=off`
  时也会生效，不需要同时开启标量/列式 JIT。
- 入口在 `src/python_udf_jit/bootstrap.py`，由 `.pth` 启动路径调用；非目标进程
  （`sys.argv[0]` 不以 `build_nusc_h265_rosbag.py` 结尾）立即返回，不 import Daft/Ray。
- 只在目标驱动脚本、CPU 指令、原版 FFmpeg/x265 指纹、原生替换库指纹与 ELF 自检、
  原生目录全部匹配时，才设置 `_AD_ORIGINAL_FFMPEG` 并把包装 `ffmpeg` 所在目录放到
  `PATH` 前面。任一条件不满足静默跳过（fail-open），不改变压缩参数、并发数和结果。
- 指纹与 CPU 要求集中在
  `src/python_udf_jit/resources/codec-acceleration-manifest.json`，不再写死在代码里。
- 清单里的 `driver_script.sha256` 与 `original.*` 是原始指纹，不能为了通过校验而修改。

## 2. 全流程：构建 -> 安装 -> 核对 -> 运行 -> 比对

### 2.0 前置条件

- 构建机：Linux AArch64，带支持 `armv8.2-a+dotprod+i8mm` 的 GCC/G++、CMake 与 make。
- 运行机：Linux AArch64，CPU 具备 `asimd asimddp asimdhp atomics i8mm`。
  库自检用 Python 标准库解析 ELF，运行机不需要安装 binutils。
- 两个 x265 源码包（构建命令会核对 SHA-256，不需要手工先算）：

| 文件名 | SHA-256 |
|---|---|
| `x265_3.5.orig.tar.gz` | `e70a3335cacacbba0b3a20ec6fecd6783932288ebc8163ad74bcc9606477cae8` |
| `x265_4.3.orig.tar.gz` | `9cfc4c23d697c849d5bee6d2b2d1ee61221883b2736b76ec99e82df3b14068de` |

### 2.1 构建改版库

构建做法：以 x265 3.5 源码为底，把 `common/aarch64` 换成 4.3 的，保留 3.5 的
8x8、16x16、32x32 正向 DCT 和 8x8 反向 DCT（以保证输出逐字节不变），补丁与编译
参数不变。流程参考过 `j1204150587-svg/ad-video-udf-runtime`（提交 `e3e7c1e`）
的 `build_native.sh` 与 README；该仓库没有明确许可证，代码已在 `udf-jit` 内
重新实现，未复制其文件。

指定本地源码目录（目录下需有上表两个文件名）：

```bash
python -m python_udf_jit.integration.codec_accel build \
  --source-dir /path/to/x265-sources \
  --build-dir /path/to/x265-build \
  --output /opt/udf-jit-codec/libx265.so.199
```

省略 `--source-dir` 时自动下载到 `<build-dir>/downloads/`；下载地址可用
`--download-base-url` 指向镜像（默认
`https://deb.debian.org/debian/pool/main/x/x265`，204 等机器可换成
`https://mirror.iscas.ac.cn/debian/pool/main/x/x265` 等镜像）：

```bash
python -m python_udf_jit.integration.codec_accel build \
  --download-base-url https://mirror.iscas.ac.cn/debian/pool/main/x/x265 \
  --build-dir /path/to/x265-build \
  --output /opt/udf-jit-codec/libx265.so.199
```

- `--output` 可省略；省略时产物在 `<build-dir>/lib/libx265.so.199`。
- `--jobs` 控制并行编译数，默认 20。
- 构建命令自身会核对：两个源码包的 SHA-256；产物的 SONAME 是 `libx265.so.199`；
  产物导出 `x265_api_get_199` 和 `x265_encoder_open_199`。任一不通过返回失败 JSON
  （如 `x265_source_fingerprint_mismatch`、`native_soname_mismatch`、
  `native_abi_mismatch`）且退出码 2。
- 成功时输出 JSON，其中 `artifact` 是产物路径，`native_libx265_sha256` 是产物
  哈希，另有 `sources`、`soname`、`exported_symbols` 等字段。204 上使用本文命令
  构建出的哈希见交付评论（构建命令不再假设各机器哈希相同）。

### 2.2 换机器重新构建后哈希会变的处理方式

不同编译环境编出的库哈希通常不同。本仓库选择：**由构建命令输出产物哈希
`native_libx265_sha256`，部署者把它写入部署清单的 `native.libx265.sha256`**。

理由：清单本来就是安装、核对、启动三处共用的唯一信任锚；只更新这一个字段可以
避免再引入一份需要同步的构建记录，也不会让两处哈希出现漂移。构建输出的 `sources`
字段仍记录本次使用的两个源码包哈希，便于追溯。`driver_script.sha256` 和
`original.*` 是原始指纹，任何情况下都不能改。

例如把清单里的该字段改为本次产物哈希（路径按实际 venv/安装位置调整）：

```bash
python - <<'PY'
import json
from pathlib import Path

manifest = Path("/path/to/venv/lib/python3.11/site-packages/"
                "python_udf_jit/resources/codec-acceleration-manifest.json")
document = json.loads(manifest.read_text(encoding="utf-8"))
document["native"]["libx265"]["sha256"] = "<构建命令输出的 native_libx265_sha256>"
manifest.write_text(
    json.dumps(document, indent=2, ensure_ascii=False) + "\n",
    encoding="utf-8",
)
PY
```

改完哈希后仍需通过下面的库自检，SONAME 或导出符号不对的库不会因为哈希匹配而放行。

### 2.3 安装与库自检

先把 `python-udf-jit` 纯 Python wheel 装进目标 venv，并把启动钩子 `.pth` 装进该
venv 的 `purelib`（否则启动核对和 `UDFJIT_CODEC_ACCEL` 开关不会被触发）：

```bash
python -m pip install --no-deps python_udf_jit-0.1.0-py3-none-any.whl
python -m python_udf_jit.bootstrap_install \
  --purelib "$(python -c 'import sysconfig; print(sysconfig.get_path("purelib"))')"
```

`libx265.so.199` 是 AArch64 平台二进制，不放进纯 Python wheel；wheel 只携带包装
脚本 `src/python_udf_jit/resources/codec_arm64/ffmpeg` 和上面的清单。用构建产物
安装并校验：

```bash
python -m python_udf_jit.integration.codec_accel install \
  --source /opt/udf-jit-codec/libx265.so.199 \
  --native-dir /opt/udf-jit-codec
# 输出 {"native_dir":"...","status":"pass",...}，退出码 0
```

若安装到包内默认目录（`python_udf_jit/resources/codec_arm64/`）可省略 `--native-dir`。
`install` 和 `verify` 放行前都会检查：清单字段与路径、`native.libx265.sha256` 与
`native.wrapper.sha256` 指纹，以及改版库的 ELF 自检（内部名字 SONAME +
接口函数导出）。版本号从清单里的 `native.libx265.filename` 推导
（`libx265.so.199` -> 需要 SONAME `libx265.so.199` 与 `x265_api_get_199`、
`x265_encoder_open_199`）。检查不依赖 binutils，用 Python 标准库解析 ELF；无法解析
时明确失败，不会当作通过。常见失败原因码：

| 原因码 | 含义 |
|---|---|
| `native_elf_invalid` | 不是可解析的 64 位小端 ELF 共享库 |
| `native_arch_mismatch` | ELF 不是 AArch64 |
| `native_soname_mismatch` | 内部名字（SONAME）与清单文件名不符 |
| `native_abi_mismatch` | 缺少 `x265_api_get_<版本>` 或 `x265_encoder_open_<版本>` |
| `native_libx265_fingerprint_mismatch` | 安装源 / 已安装库哈希与清单不符 |
| `native_artifact_fingerprint_mismatch` | 运行核对时库或包装脚本哈希不符 |

失败时输出 `{"status":"fail","reason_code":"..."}` 且退出码 2。启动时的核对也做
同样的 ELF 自检，失败则静默跳过（fail-open）。

**可选方式**：仍然可以从第三方 `ad-video-udf-runtime` wheel（或解包后的 `_ad_arm64`
目录）安装，只是不再是必需依赖：

```bash
python -m python_udf_jit.integration.codec_accel install \
  --source /path/ad_daft_runtime-0.2.1-py3-none-linux_aarch64.whl \
  --native-dir /opt/udf-jit-codec
```

单独核对已部署文件：

```bash
python -m python_udf_jit.integration.codec_accel verify \
  --native-dir /opt/udf-jit-codec
```

部署后让目标进程看到：

```bash
export UDFJIT_CODEC_ACCEL=1
export UDFJIT_CODEC_NATIVE_DIR=/opt/udf-jit-codec   # 使用默认目录时可不设
```

### 2.4 运行与生效确认

运行目标构建脚本时加 `AD_DAFT_TRACE=1`（沿用原约定）：

```bash
AD_DAFT_TRACE=1 UDFJIT_CODEC_ACCEL=1 UDFJIT_CODEC_NATIVE_DIR=/opt/udf-jit-codec \
  python scripts/data/build_nusc_h265_rosbag.py \
  --tables-dir <nuScenes 表目录> --nusc-root <nuScenes 根目录> \
  --tier s0 --out <输出目录> --workers 6
```

- 启动阶段日志应出现一行
  `[udf-jit-codec] enabled native_dir=... original_ffmpeg=...`；
- 每个实际编码子进程应出现
  `[udf-jit-codec] <native_dir>/libx265.so.199 -> <输出>.hevc`
  （s0 为 6 行，s10 为 60 行）；
- 产物应与原版逐文件 SHA-256 相同；用 `compare`（下一节）与原版输出目录比对。
- 未命中时的诊断输出为 `[udf-jit-codec] skipped reason=<原因码>`，常见原因码：
  `driver_fingerprint_mismatch`、`ffmpeg_fingerprint_mismatch`、
  `original_x265_fingerprint_mismatch`、`cpu_features_missing`、
  `native_artifact_missing`、`native_artifact_fingerprint_mismatch`、
  `native_soname_mismatch`、`native_abi_mismatch`、`native_elf_invalid`、
  `native_arch_mismatch`。

确认改版库是否真的被加载，可以运行：

```bash
LD_PRELOAD=<改版库路径> ldd $(which ffmpeg) | grep x265
```

输出应该只有改版库这一行。如果还出现 conda 环境里的原版 `libx265.so.199`，说明
改版库并没有顶替成功（例如 SONAME 或接口函数名不对），此时编译耗时不会变化。

**更换 ffmpeg 版本**：只要原始 libx265 的哈希不变，改版库不需要重编，只需更新
清单里的 `original.ffmpeg_sha256` 为新 ffmpeg 文件的 SHA-256；如果 ffmpeg 自带的
原始 libx265 也变了，才需要重新评估/构建。

### 2.5 输出比对

`compare` 按相对路径逐个比对两个输出目录里的 HEVC 和 bag 文件 SHA-256，支持传
任务输出目录（自动找 `workflow/build` 或 `build`）或直接传 build 目录：

```bash
python -m python_udf_jit.integration.codec_accel compare \
  <基线输出目录> <优化输出目录>
```

返回码：0 表示全部一致；1 表示有差异、缺文件、多文件、空文件或出错；2 表示参数
或访问错误（目录不存在、同时存在多个 build 目录、同一目录等）。输出为 JSON，
`identical` 为 `true` 表示逐字节一致。

## 3. 回滚

取消环境变量 `UDFJIT_CODEC_ACCEL`（或设为 `0`）即可关闭，无需改代码；如需彻底移除，
删除部署目录或卸载原生制品后重启相关进程。`.pth` 只在解释器启动时读取，常驻
worker 需重启后生效。

## 4. 测试

```bash
PYTHONPATH=src python -m unittest \
  tests.unit.integration.test_codec_accel \
  tests.unit.integration.test_codec_accel_build \
  tests.unit.integration.test_codec_accel_compare \
  tests.unit.test_bootstrap_install -v
```
