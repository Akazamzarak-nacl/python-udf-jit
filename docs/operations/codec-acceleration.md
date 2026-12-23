# 视频压缩向量化（AArch64 x265 编码加速）集成说明

本文件说明已合入 `python-udf-jit` 的 AArch64 视频压缩向量化能力：在
`build_nusc_h265_rosbag.py` 调起 x265 压缩视频时，把 x265 3.5 中耗时的
AArch64 计算核心替换为 x265 4.3 的 NEON/DotProd/I8MM 内核（同参数、逐字节同输出）。

## 1. 启用与边界

- **独立开关**：`UDFJIT_CODEC_ACCEL=1`。它与 `UDFJIT_MODE` 无关：`UDFJIT_MODE=off`
  时也会生效，不需要同时开启标量/列式 JIT。
- 入口在 `src/python_udf_jit/bootstrap.py`，由 `.pth` 启动路径调用；非目标进程
  （`sys.argv[0]` 不以 `build_nusc_h265_rosbag.py` 结尾）立即返回，不 import Daft/Ray。
- 只在目标驱动脚本、CPU 指令、原版 FFmpeg/x265 指纹、原生替换库指纹、原生目录全部
  匹配时，才设置 `_AD_ORIGINAL_FFMPEG` 并把包装 `ffmpeg` 所在目录放到 `PATH` 前面。
  任一条件不满足静默跳过（fail-open），不改变压缩参数、并发数和结果。
- 指纹与 CPU 要求集中在
  `src/python_udf_jit/resources/codec-acceleration-manifest.json`，不再写死在代码里。

## 2. 部署原生制品（部署层受信制品）

`libx265.so.199` 是 AArch64 平台二进制，不放进纯 Python wheel；wheel 只携带包装脚本
`src/python_udf_jit/resources/codec_arm64/ffmpeg` 和上面的清单。部署时用仓库自带的
安装器从已有 `ad-video-udf-runtime` wheel（或解包后的 `_ad_arm64` 目录）提取并校验：

```bash
python -m python_udf_jit.integration.codec_accel install \
  --source /path/ad_daft_runtime-0.2.1-py3-none-linux_aarch64.whl \
  --native-dir /opt/udf-jit-codec
# 输出 {"native_dir":"...","status":"pass",...}，退出码 0
```

若安装到包内默认目录（`python_udf_jit/resources/codec_arm64/`）可省略 `--native-dir`。
部署后让目标进程看到：

```bash
export UDFJIT_CODEC_ACCEL=1
export UDFJIT_CODEC_NATIVE_DIR=/opt/udf-jit-codec   # 使用默认目录时可不设
```

可用 `python -m python_udf_jit.integration.codec_accel verify --native-dir /opt/udf-jit-codec`
单独核对清单与已部署文件。

## 3. 生效校验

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
- 产物应与原版逐文件 SHA-256 相同；建议用原版输出目录做逐字节比对。
- 未命中时的诊断输出为 `[udf-jit-codec] skipped reason=<原因码>`，常见原因码：
  `driver_fingerprint_mismatch`、`ffmpeg_fingerprint_mismatch`、
  `original_x265_fingerprint_mismatch`、`cpu_features_missing`、
  `native_artifact_missing`、`native_artifact_fingerprint_mismatch`。

## 4. 回滚

取消环境变量 `UDFJIT_CODEC_ACCEL`（或设为 `0`）即可关闭，无需改代码；如需彻底移除，
删除部署目录或卸载原生制品后重启相关进程。`.pth` 只在解释器启动时读取，常驻
worker 需重启后生效。

## 5. 测试

```bash
PYTHONPATH=src python -m unittest \
  tests.unit.integration.test_codec_accel \
  tests.unit.test_bootstrap_install -v
```
