# AMT 访问分类与归档前读取次数

适用于从块 0 空状态开始、逐块先裁剪一个分域再执行操作的 Xatu joint 回放。只读 Trace 和已核对窗口 CSV，不打开 AMT 数据库。V18 和 V20 使用相同输入时分别核对，不能把两组样本相加。

## 先汇总已有的分类抽样

```sh
cd trie/archive/cmd/amtaccess
python3 report.py all_windows.csv sampled_report
```

使用 Python 3.10+。输入为连续的全局窗口 CSV，列与 trace_stress_test.go 相同。每 1,000 个操作抽一次，从第 0 个开始，跨窗口保持相位。其他周期可传 `--sample-every`。样本分类错误、采样总数不符或窗口缺失会终止汇总。每类操作按执行前状态分类。

- `hot_pct_existing` 沿用 Hot_Read_Hit_Rate 的分母，等于 100 × Hot / (Hot + Archived)。
- `hot_pct_all` 等于 100 × Hot / (Hot + Archived + Missing)。Missing 包括写入前不存在的键。零分母留空。
- `sampled.csv` 按类型汇总计数后计算比率。逐窗口结果见 `sampled_windows.csv`。不外推抽样计数。

## 补算精确分布

```sh
go test -v -count=3 .
go build -o amtaccess .
./amtaccess -depth 19 -sample-every 1000 < windows.bin > exact.jsonl
python3 report.py all_windows.csv exact_report --exact exact.jsonl --plot
```

每窗口一帧 LOWDXA01，按序连接，可经 stdin 流式输入。每帧含 16 字节头、每块的 8 字节块头及每条 97 字节记录、16 字节 LOWDEND1 尾。帧边界必须与 CSV 窗口对齐。程序仅使用操作码与完整状态键，复用 trie/utils 的账户和存储键生成函数。其输入须来自已校验的 joint 数据源。通过 CSV 的 Input_SHA256 验证窗口内容。不能跳过前面窗口或从中途重新初始化。

活跃表保存 Epoch 位和 uint32 计数器，溢出时报错。归档表只保存键。普通活跃读加一并保留 Epoch，缺失读不建状态。写入、复活均从零开始，读复活本身不计数。删除直接移除。只有裁剪实际移出活跃状态才产生一次事件，同一键可多次归档。末尾仍活跃的状态不计入。分域与轮转规则镜像 mpt.Trie 的 epochForKeyLocked 和 PruneNextShard。此工具不计算根、过滤器或承诺。

`report.py` 逐窗口核对输入摘要、三类操作总数、九格分类样本、Proof_Redemptions、Prune_Extracted、Live_Hot_Leaves。最后一项按 commitToBatchLocked 调用 SetMPTLiveGauges 的时点取值，即末块裁剪后、合入末块 LeafDelta 前。精确回放可为参考 CSV 的前缀。核对覆盖范围见 `coverage.json`。使用独立输出目录保存不同快照。

- `exact.csv` 和 `exact_windows.csv` 为离线回放逐操作分类结果。
- `archive_reads.csv` 为读取次数、事件数、占比、累计事件数及 CDF。可选 `--plot` 需要 Matplotlib，输出 PNG 和 PDF，横轴采用 log(1 + 读取次数) 保留零次事件。没有归档时只生成表格，不定义 CDF。
- `go test -run TestCounterMemory -v -count=3 .` 比较 8,192 个分域内 1,048,576 个相同活跃键的 GC 后堆占用，基准值为仅保存 Epoch 的 byte。差值包含对齐及 Go map 分配开销，随装载率而变化，不代表整个进程 RSS。冷键表和输入缓存不计入差值。
