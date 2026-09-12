# 离线训练计时

## 2026-09-12 统一约 2 MiB 训练输入

新增 `--uniform-training-bytes 2097152` 模式。该模式针对每个“方法×数据集×重复”确定性地生成覆盖文件首尾的等间隔整记录样本，实际字节数不小于 2 MiB；若数据集本身不足 2 MiB，则使用全量数据。相同数据集各方法生成的样本内容与 SHA-256 完全一致。每次重复均重新执行样本提取，提取时间计入该次 `training_time_s`，与 PBC 原训练计时边界保持一致。

脚本不对 PBC 做特殊排除。当前续跑不需要 PBC，因此正式命令通过 `--methods` 只选择 logzip、LogReducer、LogShrink、Cowic 和 LogCrisp。若今后显式选择 PBC，统一模式会把同样的外部样本完整交给官方 `--train-pattern` 命令。

统一模式关闭方法内的二次采样：logzip 在共享样本上完整执行 Drain；LogReducer 与 LogShrink 使用源码的 `-m Sam` 路径并将共享样本作为完整 `.sample` 输入；LogCrisp 的 Trainer 直接读取共享样本；Cowic 在必要的可逆字节转义后读取全部共享记录。`offline_results.csv` 只记录方法、数据集、重复编号、状态和总训练时间。完整的输入规模、样本规模与哈希、计时分解、模型路径和错误信息保存在 `offline_results.jsonl`、`plan.json` 及各运行目录中，用于审计与断点续跑。

Cowic 保留官方源码的 `ColumnWised`、`PhraseDict`、`Canonical` 和 `Auxiliary` 设置，并使用 `cowic_configs/<数据集>.ini` 中逐数据集配置。源码默认的 `SpecifyColumnModel=4;Timestamp;...|1;IP` 是 Apache access log 示例，并不适用于本实验的异构数据。统一 2 MiB 样本的精简校验采用 Cowic 自身的空格/括号分列规则：专用列在至少 99% 的记录中必须存在并可完整解析；`Number` 列还要求不同值比例至少为 10%，以避免把日期分量、低基数日号或近似常量误当成数值键。最终 HDFS 第 3 列、BGL 第 2 列、HPC 第 1 列和 Thunderbird 第 2 列使用 `Number`；其余数据集全部使用默认 `PhraseDict`。没有列配置为 `Timestamp`，因为样本均未满足源码要求的带时区单列格式；也没有通过阈值的稳定 IP 列。配置与逐列校验结果见 `cowic_configs/*.validation.json`。

正式运行会核对当前共享样本的字节数、记录数和 SHA-256 是否与校验报告完全一致；不一致时停止该 Cowic case，要求先重新生成配置，避免把针对一个样本确认的列提示静默用于另一份输入。该核对使用采样阶段已经产生的元数据，不重复扫描样本。

```bash
repo_root="$(pwd)"
python3 "$repo_root/experiment_suite/run_offline_training.py" \
  --root "$repo_root" --code-root "$repo_root" \
  --output "$repo_root/experiment_results/offline_training_uniform_2mib" \
  --uniform-training-bytes 2097152 \
  --methods logzip,LogReducer,LogShrink,Cowic,LogCrisp \
  --repetitions 3
```

每次运行的样本及清单位于对应 `work/<方法__数据集__重复>/training_sample.log` 和 `training_sample.json`。重复实验重新提取同一确定性样本并重新训练模型，因此总时间包含相同的数据准备工作，也不混入抽样随机性。

## 2026-09-10 修正：共享相同的 PBC 训练

正式续跑使用新增的 `run_offline_training_shared.py`，参数为 `--root`、`--code-root`、`--output`、可选 `--config` 和 `--repetitions`。该调度器保持原计时脚本不变，因此原有成功结果的签名仍可用于续跑。

PBC、PBC-Z、PBC-L 在训练模式、训练字节阈值、目标模式数、线程数和运行目录一致时，以 PBC 为共同训练代表；PBC-F 保留独立完整训练。当前配置由 155 个方法×数据集组合缩减为 117 个实际测量组合，共享映射仍覆盖全部 155 个组合。每次独立重复都有自己的 PBC 代表测量。

`offline_results.csv` 保留原始测量，包括修正前已经执行的冗余训练；不会删除或改写这些记录。新报告使用 `offline_shared_results.csv` 和 `offline_shared_summary.json`：`MEASURED` 表示实际测量，`SHARED` 表示引用同一 PBC 测量，`measurement_attempt` 指向实际来源。共享行中的时间是来源测量的时间，不是缓存读取时间，不能再相加为额外训练成本或当作独立重复。实时覆盖报告引用已有观测，最终完整性还要求原脚本的签名校验和续跑成功。

后台日志为 `console_shared.log`，结束状态为 `shared_exit_code`（0 表示完整完成）。调度器串行运行原脚本，失败后自动续跑一次。下面关于 PBC 各配置分别训练的描述仅适用于原始 `run_offline_training.py`，不适用于修正后的共享调度入口。

入口：`run_offline_training.py`。依赖同目录的 `run_experiments.py`、`query_workload.py`、`logshrink_newline_adapter.py` 和现有配置；请在原实验的 Linux 环境中运行，并确保训练程序及依赖已经安装。新脚本复用现有训练适配器，不修改原实验脚本。

## 范围

默认选择配置中需要独立训练的 logzip、LogReducer、LogShrink、Cowic、LogCrisp 和各 PBC 配置。没有独立训练阶段的方法不生成“训练耗时为 0”的结果。配置不支持的数据集在 `plan.json` 的 `excluded` 中说明。

| 方法 | 沿用的离线处理 |
|---|---|
| logzip | 当前配置下通过 Drain 生成模板；禁用已有模板直接复用。这是实验中的替代实现。 |
| LogReducer | 调用原 `training.py`，包含其内部块采样与模板训练。 |
| LogShrink | 沿用现有输入规范化、零日志头配置及模板训练流程，包含训练程序内部采样。 |
| Cowic | 可逆转义后，按配置比例提取前缀记录，调用 `compressor_cmd_tool -t`。 |
| LogCrisp | 按配置比例系统采样，调用 `Trainer`。 |
| PBC 各配置 | 按配置最小训练字节数提取完整记录，调用 `--train-pattern`。每个配置独立训练，不跨配置共享模型。 |

## 运行

以下路径为服务器示例，替换为实际的实验根目录和 Python 环境。`--root` 指数据根目录，`--code-root` 指算法代码根目录；配置中的有效 `runtime_dir` 仍优先于代码根目录。

```bash
repo_root="$(pwd)"
python3 "$repo_root/experiment_suite/run_offline_training.py" \
  --root "$repo_root" --code-root "$repo_root" \
  --output "$repo_root/experiment_results/offline_training" \
  --repetitions 1 --dry-run
```

检查计划后，去掉 `--dry-run` 执行。只运行部分方法或数据集时增加：

```bash
--methods LogReducer,LogShrink,PBC --datasets HDFS,BGL
```

`--methods PBC-L` 可作为当前 `PBC-LZMA-9-external` 的简写。默认每组测量 **1 次**；正式需要 3 次时显式使用 `--repetitions 3`。相同输出目录支持续跑，也支持从 1 次追加到 3 次：已有成功重复不再执行，缺少或失败的重复会新建目录重新训练。

默认 `--max-input-bytes 0`，使用配置指向的现有数据文件，不额外抽取实验输入。应指向原实验使用的已导出数据；如果改用原始完整数据，训练输入就随之改变。多文件数据集沿用原脚本的合并方式。训练自身的采样仍按各方法配置执行。只有确需对实验输入再采样时才显式设置 `--max-input-bytes`。

## 统计口径

| 输出列 | 含义 |
|---|---|
| `training_time_s` | 论文统计使用的总离线训练时间，从统一样本提取开始，到方法输入转换、训练准备和训练命令结束为止。该列保存在 CSV 和 JSONL。 |
| `training_command_wall_s` | 从启动训练命令至命令退出的实际经过时间；有多个训练命令时求和。包括命令内的解析、初始化、模型写出和进程启动等，不是纯模型拟合时间。仅保存在 JSONL。 |
| `offline_pipeline_wall_s` | 与 `training_time_s` 相同，用于详细审计。包含共享样本提取、方法专用输入转换、训练准备、训练命令以及包装器的必要校验。仅保存在 JSONL。 |
| `preparation_and_wrapper_wall_s` | 上述两列之差，仅表示训练命令外的前处理和包装器开销，不能解释为纯采样时间。 |
| `training_peak_rss_kib` | `/usr/bin/time -v` 记录的训练命令峰值 RSS；多命令取最大值。不是整个离线流水线的总内存，也不是各工作进程内存之和。缺少测量工具时留空。 |
| `input_size_bytes` / `input_records` | 当前实际实验输入的字节数和记录数，包括末尾无换行的最后一条记录。 |
| `effective_size_bytes` / `effective_records` | 方法输入转换后的规模；不等同于训练采样后的规模。样本文件及适配器生成的元数据保留在各次工作目录。 |
| `model_size_bytes` | 训练产物大小，不含日志和训练样本。 |

两种时间都不包含数据下载、实验输入导出/合并、运行计划生成、计时前输入/代码指纹读取，以及适配器返回后由新脚本执行的结果校验。离线总耗时适合描述“准备输入并获得模型”的实现成本；训练命令耗时可与原脚本训练阶段对应。论文应明确使用其中哪一列。

不运行压缩、解压或查询，也不单独测查询索引构建。对需要训练的方法，其训练命令内部的必要数据结构构建自然包含在相应时间中。

## 重复与缓存

- 串行执行，无额外预热；每次重复使用独立训练缓存目录，重新采样并训练，不读取旧模型。
- 不清理操作系统页缓存；输入哈希、记录计数和前一次运行均可能影响缓存，因此不能称为冷缓存实验，也不保证完全热缓存。
- 沿用训练程序的随机性。LogReducer、LogShrink 内部随机采样未额外固定种子；重复测量可能同时包含采样变化和系统波动。
- 输入、配置、包装脚本及本地训练代码/二进制指纹参与续跑匹配。Python 环境、系统库或外部依赖变化不会全部自动识别；此类变化后使用新的输出目录。不要在运行中修改代码或输入。
- `offline_summary.json` 仅在一组所请求的重复全部成功时给出均值；重复数大于 1 时给出样本标准差。失败保留记录，不填成 0，也不混入均值。

## 产物与验证

- `offline_results.csv`：逐次结果，可直接用 Excel 打开。
- `offline_summary.json`：当前请求范围的完整性、均值及标准差。
- `plan.json`、`invocations.jsonl`：最新计划及历次调用记录。
- `work/<方法和数据集及重复编号>/`：独立模型、样本、配置/指纹和 `logs/` 命令输出。
- `events.jsonl`、`errors.log`：阶段命令记录及失败详情。

验证命令：在 Linux 下进入 `experiment_suite`，执行 `python3 -m unittest test_offline_training -v`。测试使用临时小数据和模拟 Cowic/PBC 训练程序，覆盖重新训练、独立日志、续跑跳过、代码变化失效、失败汇总和无末尾换行的记录计数；不代表全部真实算法已在服务器完成训练验证。
