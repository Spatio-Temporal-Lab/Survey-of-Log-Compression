# 日志压缩统一实验程序

这个目录把 `日志压缩合并.xlsx` 里的主实验、参数敏感性和查询工作负载整理成一个统一 runner。目标是：一条命令跑完整个实验矩阵，失败不中断，并把每个 case 的状态、时间、压缩率、吞吐、内存、正确性和异常原因写入结果文件。

## 一键运行

在 Windows PowerShell 中，从仓库根目录运行：

```powershell
.\experiment_suite\run_all_experiments.ps1
```

默认会通过 WSL Ubuntu 执行，结果写到：

```text
<仓库根目录>\experiment_results\run-YYYYMMDD-HHMMSS-ffffff\
```

默认输入上限是 `100MiB`。如果原始数据集超过这个大小，runner 会用固定 seed 做随机整行块采样，保证实际输入不超过 100MiB；小数据集直接使用原文件。

基础性能实验默认按当前配置的全矩阵计划，即 19 个数据集 × 20 个方法。公开代码不可用或数据格式不兼容的格子不会从计划里删除，而是写入 `SKIPPED_UNAVAILABLE` 或 `SKIPPED_UNSUPPORTED`，便于后续回填表格时保留完整矩阵。ELISE CPU 兼容实现和缺失的 oceanbase 数据集已从正式实验配置中移除。

## 参数实验口径

`sensitivity` 严格使用工作簿“设计-4参数设置/设计-7参数敏感性”的统一外部参数，不再扫描算法内部同名参数：

- 所有 17 个当前启用的批处理算法只在 HDFS（BT1–BT4）和 cockroachdb（BJ1–BJ4）上使用 `input_block_size=20/40/60/80MiB`，共计划 136 个格子。runner 按完整日志记录切成外部输入块，各块分别执行算法，最后汇总原始大小、压缩大小、时间、吞吐、峰值内存和正确性；格式不兼容格子仍明确记录为 `SKIPPED_UNSUPPORTED`。LogBlock、PBC 系列、LogLite-BZ 和 LogLite-BL 均属于这个参数组。
- 流式算法只在 HDFS（ST1–ST4）和 cockroachdb（SJ1–SJ4）上使用 `segment_flush_size=1/4/16/64MiB`。runner 累积完整记录到目标大小后完成一个压缩段并提交，汇总 CR、摄取吞吐和峰值内存；`end_to_end_latency_ms` 是每段摄取、压缩和最终提交耗时的平均值。LogLite 系列中仅 LogLite-b 属于这个参数组。
- 单条记录大于目标大小时保留为一个超大分区，不做字节级截断。模板阈值、训练比例、字典规模、线程数、schema、window、backend 等算法私有参数固定为稳定值。
- PBC/LogLite 参数子矩阵共 56 个格子：PBC、PBC-F、PBC-Z、PBC-LZMA-9-external、LogLite-BZ、LogLite-BL 共 6 方法 × 2 数据集 × 4 档，LogLite-b 共 1 方法 × 2 数据集 × 4 档。服务器入口是 `run_pbc_loglite_parameter_server.sh`。
- 本地 WSL 入口是 `run_pbc_loglite_parameter_local.sh`；它从脚本位置自动确定实验根目录并编译两个 LogLite CLI。正式论文数据仍应使用统一服务器环境，本地结果适合功能验证或单独标注的本地实验。
- 当前 Ubuntu 22.04 服务器查询入口只运行 `LogGrep` 和 `LogCloud`。CLP-Text、μSlope（CLP-JSON）、LogCrisp、PBC、PBC-F、Cowic 及 CLP-logging Library 均不生成本轮查询格子。
- LogCloud 正式运行 Q1–Q3、Q6：原生查询结果在同一次结果读取中携带 `__row_id__`，不再为了行号映射进行第二次全 Parquet 扫描。若 LogCloud 自身因命中模板/字典而选择 brute-force 分支，只保留引擎内部这一次扫描并在日志中标明。Q4、Q7、Q8 的适配器扫描回退已移出正式查询计划；另有一次不计时全扫描仅用于正确性基线。
- 正式查询数据集固定为文本格式的 `HDFS` 和 JSON 格式的 `cockroachdb`。每个“算法 × 数据集 × 查询”先预热 1 次，再对同一条固定查询实例正式重复 100 次；CSV 显式记录最小值、中位数、平均值和最大值，并继续保留 p50、p95 和总体标准差。原生不支持或格式不兼容的组合不通过解压扫描补齐。
- Q1在LogCloud和LogGrep中统一返回全部匹配的完整日志；Q2点查询返回唯一记录，Q3保留Top-1000上限；Q6不物化日志且保持全量匹配与计数语义。
- Ubuntu 22.04 服务器使用 `run_query_server.sh`。默认工作根目录由脚本所在位置推导，也可用 `QUERY_SERVER_ROOT` 覆盖；默认执行冷缓存查询，因此需要 `sudo -E`。只有明确进行暖缓存实验时才设置 `QUERY_ALLOW_WARM_CACHE=1`。

## 建议先跑

只看计划，不执行：

```powershell
.\experiment_suite\run_all_experiments.ps1 -DryRun
```

跑一个 Apache 冒烟测试：

```powershell
.\experiment_suite\run_all_experiments.ps1 -SmokeTest -AllowWarmCache
```

只跑部分算法/数据集：

```powershell
.\experiment_suite\run_all_experiments.ps1 `
  -Experiments "main,sensitivity,query" `
  -Methods "Denum,LogCloud,LogGrep,CLP-Text,μSlope（CLP-JSON）" `
  -Datasets "Apache,Windows,BGL"
```

参数实验保留全部方法、查询实验仅跑四个正式查询方法：

```powershell
.\experiment_suite\run_all_experiments.ps1 `
  -Experiments "sensitivity,query" `
  -QueryMethods "CLP-Text,LogGrep,μSlope（CLP-JSON）,LogCloud"
```

把采样上限改成 50MiB：

```powershell
.\experiment_suite\run_all_experiments.ps1 -MaxInputMiB 50
```

禁用采样、跑全量数据：

```powershell
.\experiment_suite\run_all_experiments.ps1 -MaxInputMiB 0
```

恢复一次中断的运行：

```powershell
.\experiment_suite\run_all_experiments.ps1 `
  -Resume "D:\DOWNLOAD\论文\experiment_results\run-YYYYMMDD-HHMMSS-ffffff"
```

运行中想停，可以在对应 `run-*` 目录下新建空文件 `STOP`。runner 会在当前 case 结束后停止；已经写入 `results.csv` 的 case 恢复时不会重跑。

同一个 `run-*` 目录同时只允许一个 runner 使用。第二个进程尝试 `-Resume` 活跃目录时会立即失败并报告锁持有者；进程正常结束或异常退出后，操作系统会自动释放锁。目录中的 `.runner.lock` 会保留用于记录最近一次持有者，文件存在本身不表示仍被锁定。工作目录、阶段日志和共享缓存临时文件均带 PID，避免不同运行之间覆盖中间产物。

## 输出文件

- `results.csv`：统一结果表，每完成一个 case 立即追加。
- `summary.json`：状态计数、结果路径和是否中断。
- `events.jsonl`：run/case/stage 开始和结束事件。
- `exceptions.jsonl`：失败、缺依赖、缺数据、不支持等异常详情。
- `plan.json`：本次实际使用的配置和完整 case 列表。
- `logs/`：每个阶段的 stdout、stderr 和 `/usr/bin/time -v` 资源日志。
- `work/`：每个 case 隔离的中间文件、压缩产物和解压产物。

默认使用 `failures` 产物策略：每个成功 case 的指标写入 `results.csv` 后，立即删除对应的 `work/` 和阶段日志；失败、超时或正确性异常的现场会保留。整轮正常完成后，可重建的查询缓存也会删除。需要保留全部产物时传入 `-ArtifactPolicy all`；硬盘非常紧张且连失败现场也不保留时使用 `-ArtifactPolicy metrics`。

## 状态说明

- `OK`：执行完成；如果支持解压，会做 SHA-256 正确性校验。
- `FAILED_CORRECTNESS`：解压输出与输入不一致。
- `FAILED`：执行失败。
- `TIMEOUT`：阶段超时。
- `SKIPPED_UNAVAILABLE`：源码或运行依赖不可用，例如 WSL 中缺少必要二进制/ Python 包。
- `SKIPPED_MISSING_DATASET`：数据集文件缺失。
- `SKIPPED_UNSUPPORTED`：算法源码存在，但不支持该数据格式、查询语义或参数组合，或缺少论文/源码要求的额外模板输入。

## 重要口径

- 压缩率字段 `compression_ratio_raw_over_compressed` 是 `raw_size / compressed_size`，即原始大小除以压缩后大小，越大越好；支持解压但 SHA-256 校验失败时该字段留空，避免把有损或损坏产物计入压缩率。
- 结果中新增 `source_size_bytes`、`sampled`、`sample_method`、`sample_seed` 和 `input_path`，用于区分原始数据规模和本次实际输入规模。
- Text/半结构化方法默认不跑 JSON 数据集；格式不匹配写入 `SKIPPED_UNSUPPORTED`。
- LogBlock 使用完整输入可逆扩展：把本次有效输入全部划分为保持整条日志记录、目标大小 16KiB 的内部块，不再进行方法内部抽样；单条记录超过 16KiB 时不会截断，而是形成一个超大块并记录在 `logblock_oversize_blocks`。所有内部块都独立执行 LogBlock 和默认级别 LZ4-frame 压缩，分块过程计入压缩时间；各独立压缩帧写入一个带长度信息的顺序归档，避免大文件产生海量小文件。紧凑二进制可逆块容器包含字段布局、编码标签、未匹配物理行和换行元数据，不使用 JSON/tar；解压按块执行 LZ4 解码、逆列变换和逐字节重构，并对完整有效输入做 SHA-256 校验。通用 20/40/60/80MiB 批式敏感性实验会先形成外部分块，再完整处理每个外部分块内的全部 16KiB 内部块。
- CLP-Text 与 LogGrep 的压缩吞吐使用统一单核口径：两者均由 `taskset` 固定到 CPU 0，并设置 `OMP_NUM_THREADS=1`、`TBB_NUM_THREADS=1`；LogGrep 还显式传入 `--threads 1`。每个 case 使用独立目录运行 5 次，先计算每次 `raw MiB / wall-clock seconds`，再删除最高和最低吞吐，对剩余 3 个吞吐取算术平均。该值同时写入 `compression_throughput_mib_s` 和 `compression_trimmed_mean_throughput_mib_s`；五次原始时间、吞吐、压缩大小及保留/删除的试次编号均写入结果 CSV。`compression_time_s` 是保留 3 次墙钟时间的均值。
- LogCrisp 训练样本采用覆盖全文件的确定性均匀采样；内部 `.zst`、恢复顺序所需 `.eid` 和模板模型会被确定性 tar 打包并使用外层 `zstd -3` 二次压缩。压缩大小只统计外层归档，压缩和解压时间均包含内外两级处理；归档排除 `.zst` 已包含的重复 `.outlier` 和调试 `.zst.meta`，并单独记录匹配失败率。公开代码仍没有完整日志重建与论文中的聚合查询引擎。
- `PBC-Z` 按论文文件压缩口径执行 `PBC_ONLY | zstd -3`，`PBC-LZMA-9-external` 执行 `PBC_ONLY | xz --format=lzma -9`；压缩大小均包含 PBC 模式文件，压缩/解压计时包含两个流水线阶段。PBC-Z 不再使用会绕过二级编码的通用 `pbc -c --compress-method pbc_zstd` 文件路径。自定义 `PBC-LZ4-custom` 已在当前服务器实验中禁用。
- 所有当前有效的 PBC 系方法（`PBC`、`PBC-F`、`PBC-Z` 和 `PBC-LZMA-9-external`）均按论文第 7.3.3 节使用不少于 2 MiB（2,097,152 bytes）的完整日志行作为离线模式训练样本。runner 会从完整有效输入中做确定性系统抽样，而不是只取前缀；`--train-data-number` 传入该样本的实际记录数，而不是把字节数误作记录数；有效输入不足 2 MiB 时该格子明确记为不支持。
- PBC 参数实验在外部分块之前为每个“数据集 × 兼容训练模式”训练一次持久 pattern，并存入 `experiment_results/_pbc_training_cache`。`PBC`、`PBC-Z`、`PBC-LZMA-9-external` 共享 `pbc_only` 训练产物，`PBC-F` 使用独立的 `pbc_fsst` 产物；20/40/60/80 MiB 各档和档内所有块均复用同一模型。缓存签名覆盖有效输入哈希、PBC 二进制哈希、训练模式、pattern size、线程数和训练样本哈希。压缩吞吐及主峰值内存排除离线训练，压缩大小在每个参数 case 中只计一次共享 pattern。由于梯度已经改变，PBC 四方法在 HDFS/cockroachdb 上的 32 个参数格必须完整重跑。
- LogZip、LogReducer 和 LogShrink 的模板训练都在完整有效输入上分别执行一次，并缓存到 `experiment_results/_logzip_template_cache`、`experiment_results/_logreducer_template_cache` 和 `experiment_results/_logshrink_template_cache`。主实验与 20/40/60/80 MiB 参数分区复用缓存模板；`training_time_s`、`training_peak_rss_kib`、`model_size_bytes` 和 `model_reused` 单独记录。模板训练时间和训练峰值内存不进入压缩吞吐与压缩峰值内存，模板字节仍在每个条件中统计一次。服务器按顺序运行 LogZip/LogShrink 全量主实验和全部批式参数实验的入口是 `run_server_main_logzip_logshrink_all_batch.sh`。本地正式运行先用 `stage_logzip_logshrink_ext4.sh --stage-only` 把 `experiment_suite`、LogZip、LogShrink 和数据集同步到 `~/log_compression_ext4`，再用 `run_logzip_logshrink_retimed_local_ext4.sh` 从 WSL ext4 启动；运行器会拒绝 `/mnt/*` 根目录，结果和模板缓存也都保存在 ext4。
- 服务器 PBC 构建包含 merged-pattern 容量修复：训练器跟踪每个 pattern 缓冲区容量，并在合并结果写回前动态扩容，避免长/异构记录训练时出现 `free(): invalid next size`。构建清单必须包含 `pbc_pattern_capacity_fix=1`，配置安装器会拒绝没有该标记的旧运行时。
- PBC 和 PBC-F 主/参数实验共用官方 `bin/pbc --compress/--decompress` 入口与 PBCF2 二进制分帧，仅 `--compress-method` 分别为 `pbc_only` 和 `pbc_fsst`。压缩吞吐仍按输入字节数除以 compress 子进程墙钟时间计算；模板训练提前缓存，其 `training_time_s` 单列报告，不计入 `compression_time_s`。新运行时构建清单还必须包含 `pbc_official_file_secondary_codec=1`。
- PBC 系方法支持 `spark-event-logs`、`elasticsearch` 和 `cockroachdb` 三个 JSON 数据集。按照作者对超长记录处理方式的说明，PBC 专用预处理会识别 JSON 字符串中真正的 `\n`/`\r\n` 转义并转换为物理记录边界；表示字面量反斜杠加 `n` 的 `\\n` 不会被拆分。转换发生在训练、压缩和敏感性分块之前，结果 CSV 记录转换名称、前后记录数、拆分次数和哈希；压缩比以转换后的有效输入字节数为分母，确定性预处理时间不计入压缩时间。
- logzip 现在进入实验计划；模板从配置的 `templates_dir` 读取，或通过 `template_command`/LogPAI logparser Drain 现场生成。实验适配器会按 `LineId` 从原输入恢复精确 UTF-8 记录（包括行尾空格）、保存换行元数据、修正 Drain 相邻占位符参数提取，并通过 `logzip_decompress.py` 执行无损恢复和字节校验。
- LogReducer 使用本地源码的 `training.py`、`LogReducer.py` 和 `LogRestore.py`；先在完整有效数据集上训练一次模板，主实验及四个参数档位的所有分块复用该模板。中间目录放到 ASCII 路径，避免中文路径导致脚本失败。压缩时间采用 FAST'21 论文的计时口径，即程序输出的 `thread accum time`（各压缩工作线程耗时之和）；吞吐仍统一报告为 MiB/s，与论文的十进制 MB/s 做绝对数值比较时需换算。外部进程墙钟时间另存为 `compression_wall_time_s`，不参与论文口径吞吐计算。若压缩日志缺少该字段，case 明确失败，不回退到墙钟口径。
- LogShrink 使用公开 Python 脚本入口；当前环境如果缺 `scipy` 会记为 `SKIPPED_UNAVAILABLE`。
- Cowic 解压按索引中的实际块长分配缓冲区，短读或单条记录解码失败会返回非零，不再用部分输出计算压缩率。
- LogLite-b 和 LogLite-BL 已接入源码命令行；LogLite-BZ 需要 WSL 里安装 `zstd`。LogLite 直接编码每条记录原有的换行字节，并动态扩展 bitset，保证 CRLF、末尾换行和长记录可逐字节恢复。
- CLP-logging Library 使用仓库 `clp` 目录安装的 Python 环境，通过文件到 logging handler 的桥接脚本测试流式写入 CLP IR。解压吞吐定义为完整顺序 CLP-IR 消息解码；换行重建元数据计入压缩大小，恢复后的 UTF-8 文件以 SHA-256 校验。它不是 CLP-Text/CLP-JSON 的离线压缩口径。
- PBC-F 使用通用 `pbc_record_frames_v2` helper 调用真实的 `PBC_compressUsingPattern`/`PBC_decompressUsingPattern` record API，使 FSST 二级编码实际生效；归档采用 `PBCR1` magic 和变长长度帧，能够安全容纳任意二进制 FSST 输出。普通 `pbc -c/-d` 不作为 PBC-F 口径。
- PBC 查询默认不进入正式压缩态查询矩阵。服务器安装时显式传入 `--enable-pbc-query` 后，仅启用 PBC 的 Q1/Q2/Q3/Q6；执行路径为 `PBCR1` 逐记录解压后全扫描，计时包含完整归档解压与过滤，因此只能作为 decompression-scan 基线，不能表述为 PBC 原生压缩态谓词查询。
- 服务器安装时显式传入 `--enable-loglite-query` 后，LogLite-b/BZ/BL 启用 Q1/Q2/Q3/Q6。三个变体均完整解压后扫描；BZ/BL 的查询时间还包含外层 Zstd/LZMA 解码。LogLite CLI 的 `--decom-output-path -` 将恢复字节直接送入统一查询适配器，避免额外落盘。PBC 与 LogLite 的 JSON 查询统一使用原始完整 JSONL 记录，以维持字段点查和跨方法结果摘要的一致性；这些结果同样只能标记为 decompression-scan baseline。
