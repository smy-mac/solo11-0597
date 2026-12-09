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

`mutate` 支持可选的 `wait_ms`（非负整数毫秒，最大 600000；缺失或 `null` 保持旧行为）。当活动清单已达 64 个段、批次本会立即收到 `capacity` 时，带预算的批次会留在服务端等待后台压实释放段位，而不是让客户端自行重提；预算从整批校验（含 `wait_ms` 校验）完成后开始，只约束“等待取得写入资格”的阶段，条件仅为活动段数降到可写范围。批次校验、文档 ID 总数、修订号上界、活动段字节与 192 MiB 磁盘预算、192 KiB 帧限等限制照常生效；文档/修订/磁盘类硬拒绝仍立即返回 `capacity`，不进入等待。预算耗尽仍未取得段位时返回 `timeout`，该批不消耗修订号、不出现在后续查询、压实与重开中。一旦批次通过段位闸门开始提交，即沿用普通批次的成功、`storage_error` 与断连语义。等待中的批次是服务端排队项，最多 16 个（与应用层排队连接上限一致），超出返回 `busy`；等待期间 8 个请求执行槽与查询、普通写等其他请求照常服务。成功等待批的应答形状与普通 `mutate` 完全相同，提交顺序由实际取得修订号的顺序决定。

`query` 默认 `mode=all`、`limit=64`。文本与查询元素均先 NFKC 再 casefold，以 Unicode 字母、数字和下划线为词元字符。每个查询元素须只有一个规范化词元。合取去重，短语保留词序和重复次数。示例短语返回 `{"ok":true,"upper":2,"matches":[{"id":"a","revision":1,"positions":[0,1]}],"truncated":false}`。词位从零开始，结果按 ID 的 Unicode 码点顺序排序。`truncated` 只有在省略了更多完整命中时为真。

`compact` 唤醒后台压实并等待当前可执行工作结束，返回 `status` 字段。`generation` 是清单世代，`upper` 是提交上界，`compactions` 是持久化压实计数，`levels` 按 L0 到 L2 排列，`retired_bytes` 是等待读者释放的受管旧段字节，`capacity_rejections` 是当前进程的容量拒绝计数。`waiting_writers` 是当前留在服务端等待段位的 `wait_ms` 写批数，`waiting_limit` 是其上限（16），`waiting_committed` 与 `waiting_timeouts` 是本进程等待批的成功与超时计数。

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

段格式版本 1 的魔数是 `PRIDX\0\x01\0`，使用大端定宽区间和索引项，修订号、字符串长度、计数及词位正差使用无符号 base-128 变长整数。布局依次是 72 字节头、文档修订及墓碑、posting、词典、词典偏移表。SHA-256 覆盖头的 40 字节前缀和头之后的所有数据。`PRIM1` 清单包含 JSON 负载和该负载的 SHA-256。新段同步文件及目录后，清单临时文件同步、原子替换并同步目录，随后才发布可读视图。启动会校验界限、校验和、记录顺序、计数和 posting 所有者。仅支持该格式版本，目录需要支持独占锁、原子替换和文件及目录 `fsync` 的本地文件系统。

单目录最多 4096 个已见 ID，ID 为 1–128 字节 UTF-8。每篇最多 8 KiB 和 256 词位，词元最多 128 字节，每批最多 16 项，每帧 192 KiB，每查最多 8 个词项并返回最多 64 篇。TCP 最多八个活跃请求和十六个应用层排队连接，读取和发送各有五秒期限。活动清单最多 64 个段，受管文件预算为 192 MiB。活动段占用限制约为 96 MiB，余量用于候选、固定的退役段及清单。容量拒绝时查询仍可执行，压实在可预约空间内运行。带 `wait_ms` 等待段位的写批同样计入应用层排队上限：服务端最多同时停放 16 个等待批，第 17 个等待请求收到 `busy`；等待批不占用八个请求执行线程，因此等待期间普通写（立即 `capacity`）与查询仍由空闲执行槽处理。

常驻修订表按段计算，每段至多 4096 条；每个捕获视图最多另持有一个 4096 条的全局映射。同一查询最多持有 `8 × 64` 个 posting 流，每流缓冲最多约 4 KiB 和一条 256 词位的 posting，返回对象最多 64 条。段词典在磁盘上二分，压实每个输入只保留一条候选 posting，输出连同词典和偏移的编码缓冲受候选段预约限制。Python 容器和解释器开销计入进程 RSS。索引从不保存文档原文。

## 离线验证与测量

```sh
python3 -B -m unittest discover -s tests -v
python3 -B tools/verify_baseline.py
```

基线在临时源码副本编译和测试，运行一个预热轮和三个独立实测轮。固定种子为 27183。每轮预装 768 篇 64 词位的文档，再由两个独立客户端并发执行 48 个混合写批和 768 次查询。参考模型按返回的提交上界从原文枚举词位及滑窗。测试包含真实子进程 SIGKILL、重开、目录锁、损坏检查和被固定查询与压实的交错。输出末行是 `systems-baseline-v1` JSON，报告路径下保留日志、命令、源码摘要和报告摘要。

吞吐分母是同一个混合窗口，延迟是客户端往返时间的最近秩 p95，报告三轮中位数。峰值内存取三轮服务进程 `wait4` 的 `ru_maxrss` 最大值，包含预装及该服务的所有线程，Linux 值为 KiB，Darwin 的字节值换算至 KiB。运行时环境信息从当前环境获取，未知字段保留 `unknown`。

默认探测并使用 TCP。如果当前沙箱禁止创建 loopback 套接字，验证可使用继承的本地管道运行相同的请求帧、服务处理逻辑、客户端进程和恢复测试。报告单独标明管道传输和实测平台，管道延迟只适用于该传输。`PRI_VERIFY_TRANSPORT=tcp` 可要求 TCP，`PRI_VERIFY_TRANSPORT=pipes` 可明确选用管道。服务的测试屏障只在测试工具设置 `PRI_TEST_BARRIERS` 时使用。

### wait_ms 段位等待回归

`tests/test_wait.py` 与 `tools/wait_regression.py`（入口 `tools/verify_wait.py`）用同一种子 27183 负载复现段位上限场景：768 篇原始文档按原顺序每 16 篇装入 48 批，再提交生成的前 16 个更新批；第一次后台压实在选定四段之后、发布替换之前由 `compact_selected` 屏障暂停，装入与更新阶段不等待压实。此时 `upper=1024` 且恰有 64 个活动 L0 段。随后八个独立 CLI 客户端以 20000 ms 预算提交第 17–24 个更新批并全部停留在服务端等待；期间另一客户端的普通 `mutate` 立即收到 `capacity`，`echo echo` 短语查询按上界 1024 与独立 Oracle 逐字段一致（文档、修订号、全部起始词位、`truncated`）。恢复压实后八批在预算内全部成功，按实际返回区间还原提交历史，八个区间完整、互不重叠并覆盖 1025–1152；再核对合取与短语（含相邻更新批的删除/恢复链）和压实后的准确词位。

同一回归还覆盖：独立目录中短预算批次在段位保持已满时明确收到 `timeout`、不消耗修订号，恢复压实并重发后取得 1025–1040，重开后 Oracle 一致；16 个等待批占满等待队列后第 17 个等待请求收到 `busy`，释放后 16 批完整覆盖 1025–1280；对等待中的写批做强杀回归的两个边界（尚无等待批耐久提交；已有一个等待批耐久提交但回复未送出，由 `write_after_durable` 屏障定点），同目录重开只可见耐久完整批次前缀，之后新批从恢复上界的下一号取修订，压实后词位准确。

```sh
python3 -B -m unittest tests.test_wait -v
python3 -B tools/verify_wait.py functional   # 上述四个功能场景
python3 -B tools/verify_wait.py all            # 功能场景 + 1 预热轮 + 3 实测轮
python3 -B tools/verify_wait.py availability   # 仅可用性轮次，末行 systems-wait-v1 JSON
```

可用性轮次以事件先后为判定（普通写与查询的应答时间戳均早于释放屏障，八个等待批的完成时间戳均晚于释放），每轮使用独立数据目录与屏障目录、相同输入和并发条件，记录各阶段耗时、客户端 RTT p95 与服务 `wait4 ru_maxrss`，三轮取中位数/最大值并输出 `systems-wait-v1` 报告（证据目录含 `report.json` 与 `report.sha256`）。目标容器画像为同一本地文件系统、2 CPU、2048 MiB 内存、128 PID，可在该画像下运行：

```sh
docker run --rm --cpus=2 --memory=2048m --pids-limit=128 \
  -v "$PWD":/workspace -w /workspace python:3.11-slim \
  python3 -B tools/verify_wait.py all
```

当前运行环境的 cgroup `cpu.max`、`memory.max`、`pids.max` 已与该画像一致时，直接在本机运行即可；报告 `environment` 字段记录实际读取到的限额。
