# positional-run-index

一个 Python 3.11 标准库实现的持久化位置倒排索引。服务通过本机 TCP 接受原子文档更新、词项合取和精确短语查询。

## 启动与调用

从源码根目录执行以下命令。启动成功后控制台输出 `{"ok":true,"port":...}`，此时目录恢复与引用段校验已完成。

```sh
DATA=$(mktemp -d)
python3 -B -m positional_run_index --dir "$DATA" serve --port 0
```

在第二个终端将 `PORT` 设为实际端口，再执行以下请求。

```sh
PORT=12345 # 改为启动输出中的端口
printf '%s\n' '{"op":"mutate","operations":[{"op":"replace","id":"a","text":"红 红 红"},{"op":"delete","id":"b"}]}' | python3 -B -m positional_run_index client --port "$PORT"
printf '%s\n' '{"op":"query","mode":"phrase","terms":["红","红"],"limit":8}' | python3 -B -m positional_run_index client --port "$PORT"
printf '%s\n' '{"op":"query","mode":"all","terms":["红"]}' | python3 -B -m positional_run_index client --port "$PORT"
printf '%s\n' '{"op":"compact"}' | python3 -B -m positional_run_index client --port "$PORT"
printf '%s\n' '{"op":"status"}' | python3 -B -m positional_run_index client --port "$PORT"
```

客户端读取一个 JSON 对象并输出一个 JSON 对象。TCP 绑定 `127.0.0.1`，每个连接发送一行 UTF-8 JSON 后读取一行应答。`mutate` 先验证整个有序批次，再返回包含两端的 `first_revision`、`last_revision`。同批次内每项占用一个编号，同 ID 最后一项生效。删除未知 ID 会创建墓碑，空文本可创建空文档。断连时可能已提交。客户端没有自动重放，人工可核对 `status.upper` 和当前文档的查询结果，必要时停掉其他写入者后再核对。重新发送同一批次会产生新修订。

`query` 默认 `mode=all`、`limit=64`。文本与查询元素均先 NFKC 再 casefold，以 Unicode 字母、数字和下划线为词元字符。每个查询元素须只有一个规范化词元。合取去重，短语保留词序和重复次数。示例短语返回 `{"ok":true,"upper":2,"matches":[{"id":"a","revision":1,"positions":[0,1]}],"truncated":false}`。词位从零开始，结果按 ID 的 Unicode 码点顺序排序。`truncated` 只有在省略了更多完整命中时为真。

`compact` 唤醒后台压实并等待当前可执行工作结束，返回 `status` 字段。`generation` 是清单世代，`upper` 是提交上界，`compactions` 是持久化压实计数，`levels` 按 L0 到 L2 排列，`retired_bytes` 是等待读者释放的受管旧段字节，`capacity_rejections` 是当前进程的容量拒绝计数。

成功退出为 0，结构化操作或启动失败为 1，参数错误为 2。错误对象含 `code` 和 `message`。

| 错误码 | 含义 |
| --- | --- |
| `invalid_request` | 请求格式、参数、词元或帧超限 |
| `capacity` | 文档 ID、修订号、段数或磁盘预约超限，整个批次未消耗修订号 |
| `busy`、`timeout` | 排队已满或到达截止时间，断连写入须按未知结果核对 |
| `directory_locked` | 同目录已被另一进程独占 |
| `open_failed`、`listen_failed` | 恢复校验或监听失败 |
| `storage_error`、`unavailable` | 存储阶段出错，实例进入故障状态 |
| `transport` | 客户端连接或收发系统调用失败 |

使用 Ctrl-C 或 SIGTERM 退出，然后用相同 `DATA` 和 `serve --port 0` 重开，客户端改用新端口。恢复严格以活动清单为根，引用段缺失或损坏会拒绝打开。

## 存储与资源

每个写批创建一个 L0 段。单个后台工作者在 L2、L1、L0 的顺序中选择首个至少有四段的层，选该层在清单发布顺序中最早的四段。L0 合到 L1，L1 合到 L2，L2 达阈值时在底层重写。归并流式处理按词项和文档排序的 posting，保留被选段中最新修订的完整词位和墓碑。每次发布把选中段换成新段并保留并发发布的其他段。查询固定捕获的视图，词典查找和 posting 读取在发布锁之外。旧文件在所有读者释放后回收。

段格式版本 2 的魔数是 `PRIDX\0\x02\0`，版本 1 的魔数是 `PRIDX\0\x01\0`，两者都使用大端定宽区间和索引项，修订号、字符串长度、计数及正差使用无符号 base-128 变长整数。布局依次是 72 字节头、文档修订及墓碑、posting、词典、词典偏移表。SHA-256 覆盖头的 40 字节前缀和头之后的所有数据。`PRIM1` 清单包含 JSON 负载和该负载的 SHA-256。新段同步文件及目录后，清单临时文件同步、原子替换并同步目录，随后才发布可读视图。启动按魔数分派解析器并校验界限、校验和、记录顺序、计数和 posting 所有者。版本 1 段保持完整可读，旧版本写好的目录无需改写任何活动段即可直接打开；新写批和压实输出版本 2，归并可混合两种格式，因此升级前后写入的数据会在同一压实中被处理。仅支持这两种格式版本，目录需要支持独占锁、原子替换和文件及目录 `fsync` 的本地文件系统。

版本 2 的文档表按 ID 排序，文档序号（docno）就是其从零开始的隐式行号。posting 不再为每条记录重复文档 ID 字符串和修订号，而是按词项编码严格递增的文档序号正差（该词项首条为 `docno + 1`），随后是词位数和严格递增的词位正差；文档 ID、修订和墓碑仍只在文档表保存一份。词项词典在磁盘上二分，posting 按区间流式读取，查询单个词项不会把整个段的词位装入内存。即使校验和正确，文档序号或词位记录本身无效仍会在打开时被拒绝。版本 1 段在每条 posting 内保存完整文档 ID、修订号和词位正差，仅用于读取历史目录。

单目录最多 4096 个已见 ID，ID 为 1–128 字节 UTF-8。每篇最多 8 KiB 和 256 词位，词元最多 128 字节，每批最多 16 项，每帧 192 KiB，每查最多 8 个词项并返回最多 64 篇。TCP 最多八个活跃请求和十六个应用层排队连接，读取和发送各有五秒期限。活动清单最多 64 个段，受管文件预算为 192 MiB。活动段占用限制约为 96 MiB，余量用于候选、固定的退役段及清单。容量拒绝时查询仍可执行，压实在可预约空间内运行。

常驻修订表按段计算，每段至多 4096 条；每个捕获视图最多另持有一个 4096 条的全局映射。同一查询最多持有 `8 × 64` 个 posting 流，每流缓冲最多约 4 KiB 和一条 256 词位的 posting，返回对象最多 64 条。段词典在磁盘上二分，压实每个输入只保留一条候选 posting，输出连同词典和偏移的编码缓冲受候选段预约限制。Python 容器和解释器开销计入进程 RSS。索引从不保存文档原文。

## 离线验证与测量

```sh
python3 -B -m unittest discover -s tests -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_footprint.py
```

`verify_footprint.py` 在同一本地文件系统和同一资源形态（cgroup 的 2 CPU、128 PID，以及 2048 MiB 地址空间 rlimit）下对照冻结版本与当前版本。它用 `git archive` 物化冻结基线源码，每个版本先跑一轮预热，再在三个独立空目录各实测一轮：单客户端按文档 ID 顺序以每批 16 篇预装种子 27183 的 768 篇 64 词位文档，每批后等待 `compact`，在最后一次压实返回且无退役段后按文件逻辑长度统计活动段（清单和锁除外，也没有其他新增持久文件），随后用新进程重开同一目录复核字节数并按独立 oracle 核对查询。当前版本三轮均约 116 KiB，冻结版本约 374 KiB；预算上限为 225,000 字节，提交上界为 768。

基线在临时源码副本编译和测试，运行一个预热轮和三个独立实测轮。固定种子为 27183。每轮预装 768 篇 64 词位的文档，再由两个独立客户端并发执行 48 个混合写批和 768 次查询。参考模型按返回的提交上界从原文枚举词位及滑窗。测试包含真实子进程 SIGKILL、重开、目录锁、损坏检查和被固定查询与压实的交错。输出末行是 `systems-baseline-v1` JSON，报告路径下保留日志、命令、源码摘要和报告摘要。

吞吐分母是同一个混合窗口，延迟是客户端往返时间的最近秩 p95，报告三轮中位数。峰值内存取三轮服务进程 `wait4` 的 `ru_maxrss` 最大值，包含预装及该服务的所有线程，Linux 值为 KiB，Darwin 的字节值换算至 KiB。运行时环境信息从当前环境获取，未知字段保留 `unknown`。

默认探测并使用 TCP。如果当前沙箱禁止创建 loopback 套接字，验证可使用继承的本地管道运行相同的请求帧、服务处理逻辑、客户端进程和恢复测试。报告单独标明管道传输和实测平台，管道延迟只适用于该传输。`PRI_VERIFY_TRANSPORT=tcp` 可要求 TCP，`PRI_VERIFY_TRANSPORT=pipes` 可明确选用管道。服务的测试屏障只在测试工具设置 `PRI_TEST_BARRIERS` 时使用。
