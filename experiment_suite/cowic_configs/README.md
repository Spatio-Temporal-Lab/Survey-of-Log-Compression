# Cowic 逐数据集列配置

这些配置从 Cowic 官方 `config.ini` 生成，保留 `ColumnWised`、`PhraseDict`、`Canonical`、`Auxiliary` 和 `Delta`。官方 Apache access log 示例中的 `Timestamp` 与 `IP` 提示已按数据集重新判断，不直接复用。

## 固定选择规则

- 按 Cowic `spliter.cpp` 的空格及成对括号规则进行 1 起始列编号。
- 专用列须在至少 99% 的统一 2 MiB 样本记录中存在，并且至少 99% 的记录可按声明类型完整解析。
- `Number` 只接受无前导零的无符号十进制数、值不超过 `uint32`，且不同值比例至少为 10%。这一附加条件用于筛除日期分量、日号和近似常量。
- 未通过规则的列使用源码默认 `PhraseDict`。没有通过校验的带时区单列时间戳或稳定 IP 列。
- 配置选择不使用压缩率或训练速度结果，避免按最终性能挑选参数。

## 最终配置

| 数据集 | 专用列配置 | 说明 |
|---|---|---|
| HDFS | `3;Number` | 进程标识列 |
| BGL | `2;Number` | epoch 事件标识列 |
| HPC | `1;Number` | 事件标识列 |
| Thunderbird | `2;Number` | epoch 事件标识列 |
| Hadoop、Spark、Zookeeper、OpenStack、Windows、Linux、Mac、Android_v1、HealthApp、Apache、OpenSSH、Proxifier | 无 | 各列使用默认 `PhraseDict` |

每个 `<数据集>.validation.json` 保存样本字节数、记录数、SHA-256、列存在率、解析成功率和不同值比例。正式运行只接受与这些元数据完全一致的共享样本。
