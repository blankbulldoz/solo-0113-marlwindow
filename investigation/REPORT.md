# ribbon 慢读取归因与在线调档交接报告

日期：2026-12-12 ｜ 分支：task/r008-run-cf62dyz ｜ 服务进程：PID 529（全程未重启，实例 `13f1979d…`）

## 1. 结论速览

| 现场 | 值班观测 | 复现结果（基线） | 拖住读取的阶段 | 调档后 |
| --- | --- | --- | --- | --- |
| A：六路并发取不同页 | 尾部约 142 ms | p95 143.9–144.4 ms（多轮） | **闸口排队等待 + 每冷页 42 ms 冷读间隔等待**；真实介质读仅约 0.1–0.2 ms，展开约 2–3 ms，发送约 1–3 ms | p95 56.2–66.4 ms（< 90 ms 达标） |
| B：单连接收头后暂停 85 ms | 约 134 ms | 132.2–141.1 ms | **客户端接收阶段（socket 写阻塞）**；服务端 prepare 仅约 45 ms，send 阶段 86–92 ms ≈ 暂停时长 | 133.5–135.7 ms，**不随调档改善** |

调档动作（可逆，同进程在线发布）：`workers 2 → 6`，其余四项不变；调档后用 `/api/profile/restore` 复原回基线代次。全部明文 SHA-256 与 `/api/shelves/ribbon` 清单逐页核对一致，无坏页、无错误计数。

## 2. 复现条件与策略设定

- 样本：`python3 -m marlwindow.demo` 的确定性合成包；ribbon 含 8 个 2 MiB 页，压缩片仅 21.5–22.5 KB（高压缩率，刻意放大“等待 vs 真实读”的差异）。
- 值班基线（在线发布，非进程默认值）：
  `workers=2, queue=32, wait_ms=1000, read_gap_ms=42, resident_bytes=0`
  - **关闭驻留**：`resident_bytes=0`，每页每次都是冷读（响应头 `X-Residency: expanded`，事件簿无 `hit`）。
  - **2 个还原名额**：`workers=2`。
  - **42 ms 冷读间隔**：`read_gap_ms=42`，在 `Service.restore` 中于介质读之前 `sleep`（`marlwindow/service.py:55-56`）。
- 现场 A：6 个客户端线程经 `Barrier` 同时发起 6 个**不同** ribbon 页请求；现场 B：裸 TCP 连接，读到响应头分隔后 `sleep(85ms)` 再排空正文。

## 3. 四类因素如何被区分（不靠总耗时、不靠累计 I/O）

### 3.1 等待（冷读间隔）vs 真实介质读 —— `gapcheck.py` 对照

驻留保持 0，仅切换 `read_gap_ms` 42 ↔ 0，各做两次单冷页读（原始数据 `runs/gapcheck-*.json`）：

| read_gap_ms | 服务端 read_ms（含 sleep） | expand_ms | `/proc/self/io` 增量 read_calls | physical_read_bytes 增量 |
| --- | --- | --- | --- | --- |
| 42 | 42.2–44.2 | 2.1–2.2 | 8 | **0** |
| 0 | **0.05–0.24** | 2.1–2.4 | 8 | **0** |

推断：
- gap 归零后 `read_ms` 从约 43 ms 塌缩到 0.2 ms 以内，差值（约 42 ms）即为 `time.sleep` 等待；**真实介质读（约 22 KB）本身只要 0.1–0.2 ms**。
- `expand_ms` 两次都在 2.1–2.4 ms，与 gap 无关，展开成本稳定且小。
- `physical_read_bytes` 增量恒为 0：文件常驻内核页缓存，Linux 累计 I/O 数字既看不到 42 ms 等待，也量不到真实延迟；`syscr`（read_calls）只反映调用次数（每次读约 8 个系统调用：清单/字典/包等），同样无法归因。**这正面验证了“不能凭累计 I/O 数字断定原因”。**

### 3.2 闸口排队 —— 事件簿 `queue_ms` 的批次阶梯

现场 A 基线 3 波 18 个请求的服务端 `queue_ms` 呈三个清晰阶梯（`probe-123771.json` 等）：

| 批次（2 名额） | queue_ms | 单请求客户端收齐 |
| --- | --- | --- |
| 第 1 批 2 个 | ≈ 0 | ≈ 47 ms（≈ 42 ms 等待 + 2–3 ms 展开 + 发送） |
| 第 2 批 2 个 | ≈ 45–49 ms | ≈ 93–97 ms |
| 第 3 批 2 个 | ≈ 90–95 ms | **≈ 141–149 ms（尾部）** |

每批耗时 ≈ 42 ms 间隔 + 约 3 ms 展开/读 + 约 1–2 ms 发送。六路在 2 名额下必须分 3 批，尾部请求先排队约 94 ms，再自身冷读约 45 ms，合计约 140 ms，与值班台 142 ms 吻合。**慢在名额调度产生的排队，不是盘、不是 CPU。**

### 3.3 客户端接收 ——  prepare/send 两阶段事件 + 线程/TCP 现场

现场 B（`probe.py` 的 `slow_paused_read`）同一 `X-Read-Id` 串联两阶段事件：

- 客户端：响应头约 45.5 ms 到达 → 主动暂停 85 ms（期间不收正文）→ 恢复后约 1.0 ms 排空 → 总收齐约 134 ms。
- 服务端：`prepare` 事件 `elapsed_ms ≈ 45`（queue≈0、read≈43 含 42 ms sleep、expand≈2.2，全部正常）；`send` 事件 `elapsed_ms ≈ 86–92`，`outcome=sent`、`bytes=2097152`。
- 进程证据（`threads.py`，`runs/threads-*.json`）：暂停窗口内连续 12 次采样（约 84 ms），HTTP 处理线程始终为 **`S` 可中断睡眠**，`utime/stime` 不增长、`delayacct_blkio_ticks=0`（无块 I/O 等待，若是磁盘等待应为 `D` 态）；`/proc/net/tcp` 中该连接全程 `ESTABLISHED`。这正是 `wfile.write` 在 socket 发送缓冲被对端接收窗口顶满后阻塞的特征——**等待来自客户端接收，不占介质、不占 CPU**。
- 注意：发送在 `gate.admit()` 上下文内进行（`service.py:48` 的 with 块覆盖到 `restore` 返回，`delivery.send_page` 在其后但同一次请求处理内释放名额），慢客户端会占住一个还原名额直到排空；单连接场景下名额无竞争，所以排队项为 0。

### 3.4 展开（inflate）

所有样本 `expand_ms` 稳定在 2.1–12 ms（偶发调度抖动略高），与两种慢现场的量级无关，排除展开为瓶颈。

## 4. 在线调档对照（可逆）与为何 B 不改善

- 动作：带 `expected` 代次条件 `POST /api/profile/publish`，仅把 `workers` 2 → 6（上限 24，合法），`read_gap_ms=42`、`resident_bytes=0` 等保持不变，生成新代次（如 21→22）。
- 同负载重放现场 A：6 路一次全部入场，`queue_ms` 全部 ≈ 0，每请求只付自身一次 42 ms 冷读间隔，**p95 56.2–66.4 ms，稳定低于 90 ms**；18 个请求全部 200、摘要全对。
- 同负载重放现场 B：总收齐 133.5–135.7 ms，`send` 仍 88.7 ms，与调档前 88.6 ms 几乎相同。
- **为何 B 不会随加名额改善**：B 的 85 ms 耗在客户端不收数据导致的 TCP 接收窗口背压，发生在服务端发送阶段；该延迟既不经过闸口排队（单请求 `queue_ms≈0`），也不是冷读间隔。加名额只消除“等入场”，对已经在连接上阻塞的写操作没有作用。能改善 B 的方向在客户端/传输侧（提高接收节奏、调 SO_RCVBUF、或服务端把发送挪出入场临界区——本次不改代码，仅记录为后续可选优化）。
- 可逆性：调档后 `POST /api/profile/restore` 指向历史基线代次，以新代次生效；复原后配置与基线逐字段相等，ribbon 正常读 200 且摘要一致。

## 5. 同进程不中断证据

- 全程同一 PID/instance（`/api/state` 采样），无重启。
- 调档窗口内后台连续性探针每 20 ms 读一次 `ribbon/0`：调档前后共 5 次读取全部 `ok=true`，响应头代次同时出现新旧两个 edition（如 `['21','22']`），证明发布瞬间在途与后续读均未中断，符合“降低名额不影响已入场读取、新请求按新代次入场”的语义。
- 代次链路（最近一次完整运行）：基线 21 → 调档 22 → 复原 23；历史保留在最近 24 代以内，restore 目标始终可解析。
- 运行结束时服务停在**复原后的基线配置**（workers=2/read_gap=42/驻留=0），`totals` 中 prepare/send 全为成功，无 queue_full、queue_expired、send_aborted。

## 6. 明文摘要核对

- 所有 A 波次（每轮 12–18 个 2 MiB 响应）与 B 的完整 2 MiB 正文，客户端用 `hashlib.sha256` 实收字节计算，与清单 `sha256` 逐页比对：报告中 `all_digest_ok=true` / `digest_ok=true`，HTTP 均为 200，实收长度均为 2097152 字节。
- B 的响应头同时含 `X-Page-SHA256` 与 `X-Residency`（`header_present=true`），整页摘要以客户端实算为准。

## 7. 接班人重跑材料

```bash
# 一键：独立临时样本 + 独立端口服务 + 三类探针 + 自动收尾
bash investigation/rerun.sh 8077

# 或对已运行的服务分步执行
python3 -m investigation.gapcheck                 # 42ms vs 0 冷读对照（含 /proc 增量）
python3 -m investigation.probe all --waves 3      # 两现场复现 + 调档 + 复原 + 连续性
python3 -m investigation.threads                  # 暂停期间线程状态(/proc/<pid>/task)与 /proc/net/tcp
```

| 文件 | 责任 |
| --- | --- |
| `investigation/probe.py` | 基线发布、A/B 两现场、workers 2→6 调档、restore 复原、连续性探针、摘要核对 |
| `investigation/gapcheck.py` | 冷读间隔开关对照，分离 sleep 等待与真实介质读，附 /proc I/O 增量 |
| `investigation/threads.py` | B 现场阻塞期间线程调度态、块 I/O delay、TCP 连接态采样 |
| `investigation/rerun.sh` | 全新临时环境端到端重跑，产物落到 `investigation/runs/rerun-时间戳/` |
| `investigation/runs/*.json` | 本次及重跑的全部原始观测（逐请求阶段计时、客户端时序、进程快照、代次历史） |

判定口径备注：客户端时间用 `time.monotonic` 包住整个请求/分段；服务端阶段时间来自 ReadLog 的 prepare（queue/read/expand）与 send 两类事件，以 `X-Read-Id` 串联；进程侧用 `/proc/self/{status,io,stat}`、`/proc/<pid>/task/<tid>/stat` 与 `/proc/net/tcp` 交叉验证。容器内无 strace 权限，未使用追踪工具。
