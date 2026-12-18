# V20 分段回放约定

适用于 TestArchiveStemTraceStress 与 TestTrieTraceCompare 的六表联合回放。

1. 正式试验将 JOINT_MANIFEST 指向本次**整个区间**的固定 JSON 数组。每项至少含 first、last、framed_input_sha256。每窗 16,384 块，末窗可缩短。两个驱动按每行实际输入校验分帧摘要。切勿把当前下载包或当前检查点这一段的清单当成全程清单。
2. 每段照常传入本段的起止块和全新输出目录。后续段用 JOINT_RESUME 指向上一段成功关闭并验收的目录。分段必须在完整窗口结束，唯一例外是全程末窗。每 32 窗及全程结束手动压实一次，跨进程连续计数。metadata.json 的 joint_run 和 checkpoint.json 的 Run 保存全程参数。
3. 无清单时可以用 JOINT_RUN_LAST 指定全程结束块。块 0 起的旧千万块流程默认结束于 9,999,999。其他起点无上述参数时把第一次调用当作完整单段。没有清单时只校验单个文件摘要，无法绑定全局输入。
4. 固定二进制、驱动选项、并行度、内存环境、计时选项及输入清单。若另行导入初态，导入器应先校验初态，再将其摘要通过 JOINT_SEED_SHA256 传给每一段。该参数只绑定传入的标识，不替代导入核验。硬内存限制、操作系统和外部输入的可信来源由启动器另外记录。
5. 不同消融组各自起跑。旧检查点没有运行标识，用原二进制延续。新程序在复制数据库前拒绝无标识或参数不匹配的检查点。程序退出失败时退回上个验收点，不能单凭 checkpoint.json 存在就发布本段。
6. 每窗持久化后记录压实前大小。Manual_Compact 标识手动压实，返回时的目录字节数可能包含待清理文件。正式比较应在对应段末关库后另存稳定的文件清单及大小。非 Unix 的 allocated_bytes 为 -1，表示本驱动未采集分配块大小。

## V20 单层 MPT 和 AMT 的状态表示

`TestTrieTraceCompare` 选择 `-traceCompareEngine=mpt` 或 `TestArchiveStemTraceStress` 选择 `-traceStressHotLayer=mpt` 时，六表联合回放采用 [compact-rlp-v1](values.go)。旧二进制使用的 32 B 值摘要无法还原原值，新回放从同一初态另建库。固定宽度的 Verkle 和二进制热树路径保留 `keccak256-v1`。此处不改变节点引用、DMT 或 ECMH 的内部哈希规则。

| 操作 | 32 B 键 | 写入值 |
|---|---|---|
| 账户写 | `BinaryTreeBasicDataKey(address)` | `RLP([knownMask,balance,nonce])`，4–44 B |
| 非零槽写 | `BinaryTreeStorageSlotKey(address,slot)` | 去前导零后按 RLP 字节串编码，1–33 B |
| 零槽删除 | 同一槽键 | 操作码 6 执行删除。操作码 5 携带零值视为格式错误 |
| 读取 | 同一账户或槽键 | 直接查询树，保留 AMT 读复活逻辑 |

账户标记的最低位表示已知余额，次低位表示已知 nonce。整数均按最短大端编码。未观测字段的数值位置填零，通过标记与已知零区分。账户包含合约地址的余额和 nonce，合约槽独立入树。代码、代码哈希和每个账户的存储根不在单层投影中。每条输入操作固定 97 B，存储值为可解码的变长字节，归档载荷保留同一键值。没有额外的值哈希反查库。

`metadata.json` 的 `value_rule`、`joint_run.ValueEncoding` 与 `checkpoint.json` 的 `Run.ValueEncoding` 必须一致。缺少编码标识或编码不同的检查点在复制数据库前被拒绝。为跨布局核验，保存和重开时按键排序，逐条解码为 41 B 账户或 32 B 槽，再计算 `SHA256(concat(key || Keccak256(decoded)))`。此逻辑摘要仅用于核对，不能作为数据库格式兼容的依据。不同引擎可有不同的物理根。

正式配对使用相同的完整窗口清单和共享补充输入，确认 `CompletionSHA256` 已记录并且没有生成 `accounts.bin`。分别报告主库、归档库和合计，区分压实前后文件长度和固定记录集下启用 Snappy 的效果。

定向验证命令如下。树测试包还有独立的大规模压力测试，会清空指定的数据目录，不应把整包测试当作冒烟测试运行。

```bash
go test -count=1 ./internal/jointreplay/...
go test -count=1 -run '^TestXatuCompactHeights$' ./trie/archive ./core/tree_test
```

## V20 共享账户补全输入

在同一数据集上跑多组 AMT 和 Flat-MPT 时，优先把账户的部分写在数据准备阶段补齐。树的普通读取、查无、槽、复活、裁剪及原始操作顺序都保持不变。原始 LOWDXA01 仍驱动回放，原有 Input_SHA256 校验不变。补充文件只在账户写入时顺序消费，不提供任何按地址查值的能力。

### 预处理一次

1. 使用原六表的可信全程窗口清单，逐窗保留 first、last、framed_input_sha256、counts 中的 blocks、ops、account_write 和 account_mask_1/2/3，计数为零可省略。生成器和回放进程使用完全相同的清单字节。独立输入校验表 files.json 以千块起始高度的十进制字符串为键，每项含 balance_diffs 和 nonce_diffs，值各为 [文件字节数, SHA-256 十六进制]。只从已有可信清单导出。原始目录下两张表均为 表名/千块起始高度.parquet。
2. 在仓库根目录编译。数据准备机一次性保留账户状态，给足内存。下列命令适用于从块 0 开始的空状态。投影脚本固定 DuckDB 1.2.2，按交易、地址合并两个字段，遵循原六表读取器的余额字节序。

```bash
set -euo pipefail
go build -o accountfill ./internal/jointreplay/cmd/accountfill
python3 -B internal/jointreplay/cmd/accountfill/project.py "$projected" files.json windows.json |
  ./accountfill -manifest windows.json -out new-supplements
```

3. 非零起点必须另传 `-seed-accounts`、`-seed-accounts-sha256` 与 `-seed-sha256`。前两项指向该起点之前的有序账户投影及文件摘要，每条为 20 B 原地址、1 B 已知位、32 B 余额和 8 B nonce。两字段按原读取器顺序编码，未知字段全零，已知的零值保留对应位。最后一项为经过独立核验的完整逻辑初态 ID，与 JOINT_SEED_SHA256 一致。补全任务不负责向树导入初态，启动器须核实账户投影确实来自该初态。
4. Python 向生成器发送按区块、交易、地址严格递增的定长 69 B 记录。顺序为 4 B 区块、4 B 交易、1 B 原写入掩码、20 B 地址、32 B 余额、8 B nonce。整数字段按大端编码。窗口结束记录为 4 B 末块和 65 B 零值。完整组成功退出且 index.json 落盘后才可发布。失败时保留诊断，新任务使用新目录。

### 每组消费

```bash
export JOINT_MANIFEST=/data/windows.json
export JOINT_COMPLETIONS=/scratch/input/index.json
```

把当前回放段所需的 b<窗口首块>.acct.gz 文件与全程 index.json 放在同一目录。无需一次下载全部补充文件。设置 JOINT_COMPLETIONS 后，两个驱动均不打开本地账户数据库，不在检查点写 accounts.bin。检查点 Accounts 为空，Run.CompletionSHA256 绑定完整索引。缺文件、改清单、改初态、改索引或中途切换模式会报错。未设置该变量时继续使用本地账户旁表，适合旧流程对照。正式启动前应核对 metadata.json 中的 joint_run.CompletionSHA256。已有运行任务和检查点不能直接切换。

每窗先是所有单字段写的已知位图，按顺序从字节最低位开始，每条 1 bit，末字节高位补零。之后按输入顺序，只写余额时附加 8 B nonce，只写 nonce 时附加 32 B 余额。双字段写、读和槽均不附加数据。消费端检查压缩文件 SHA-256、字段计数、位图、结尾和账户写序列摘要。每笔写入摘要覆盖 4 B 区块号、4 B 交易编号、1 B 原掩码、20 B 地址和 41 B 合成值。整窗校验通过后才能记为有效结果。最终验收仍应核对原始输入、重开、逻辑状态和同引擎根。

单列预处理成本、共享压缩输入体积及每组读取成本。按窗预取的文件、解压与缓存计入实验机实际资源和端到端墙钟。此处只解决扁平账户投影的输入补全，不能据此声称保存了原生以太坊账户全值。

## 本地账户旁表

AMT 和 Flat-MPT 的联合输入解码器共用 [Accounts](accounts.go)。只有只写余额或只写 nonce 的记录需要补全另一字段。先看最多 16,384 个地址的待写批次，再查本段本地 LevelDB，最后查上一段只读 accounts.bin。全字段写、普通读和所有槽操作均跳过旧值查询。全字段为零仍保留已知掩码。运行中不会逐条访问 OSS。

- 上段 accounts.bin 按地址升序，每条 20 B 地址和 41 B 账户值。重开时顺序校验 SHA-256 和排序，每 128 条留下一个 20 B 页首地址。查到页后只读该页。保存时归并旧文件和本段增量，重核旧流摘要，按原格式输出，避免构造全量地址列表。每段仍需顺序扫描上段账户文件并写出新文件。
- 临时增量库在新输出目录的 .accounts-*，块缓存 64 MiB、写缓冲 16 MiB。正常结束清理，意外退出时临时库不作为恢复来源。预留磁盘时额外计入这部分、前后两份 accounts.bin 及压实空间。页缓存、稀疏索引和其他结构的内存另计。
- 旁表属于输入解码，位于每块树操作计时前。单独记录端到端墙钟、磁盘和整组内存峰值，避免用树计时推断供数开销。旧实验继续使用原二进制，切换程序仍须遵守检查点身份校验。
