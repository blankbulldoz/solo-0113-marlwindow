# 垩窗

垩窗供恢复客户端从只读备份卷还原已核验的明文页。值班台可在服务持续读写连接期间查页、观测冷热负载并发布或复原当前进程的还原策略。

## 本地运行

需要 Python 3.11 或更新版本，使用标准库。Linux 下可读到实际 `/proc` 进程与 I/O 指标，其他系统的相应采样字段为空。

```bash
python3 -m marlwindow.demo --out .marlwindow/archive
python3 -m marlwindow --archive .marlwindow/archive
```

样本命令要求空目录。启动后打开 `http://127.0.0.1:8063`。卷清单示例和恢复入口如下。

```bash
curl -s http://127.0.0.1:8063/api/shelves/mosaic
curl -s -D /dev/stderr -H 'Range: bytes=0-31' http://127.0.0.1:8063/api/pages/mosaic/0 -o page-prefix.bin
python3 -m examples.traffic mixed --clients 8 --waves 3
```

- `mosaic` 含不同大小的小页、两套字典和 16 KiB 空洞。第 0、1、4 页共用一套字典，第 2 页使用另一套，第 5 页为无字典压缩页。第 3 页缺失。
- `kiln` 含 12 个 1 MiB 页，偶数页为原样页，奇数页为 DEFLATE 页。
- `ribbon` 含 8 个 2 MiB 页，前 4 页使用与 `mosaic/2` 相同的字典，其余页用无字典 DEFLATE。

`examples.traffic` 以实收的 HTTP 正文验证整页摘要，报告客户端 p95、状态、命中情况、实例身份和前后计数。`repeat` 同时读 `ribbon/0`，`sweep` 遍历 `kiln`，`mixed` 并行读取大页和索引页。可通过 `--url` 指向隔离节点。默认策略为 4 个还原名额、32 个等待名额、1 秒等待上限、0 冷读间隔和 4 MiB 驻留额度。

## 在线换源（单卷接续）

某个卷的压缩片损坏（如 `ribbon/0` 返回 422 而邻页可读）时，可用同一演示归档重新生成的备用介质**只替换该卷的来源**，其他卷仍读原介质，服务进程实例不变：

```bash
# 1) 复演值班现场：生成演示包并打坏 ribbon 首个压缩片
python3 -m marlwindow.demo --out /tmp/ribbon-live
python3 - <<'PY'
from pathlib import Path
p = Path('/tmp/ribbon-live/ribbon.pack')
with p.open('r+b') as f:
    b = f.read(1); f.seek(0); f.write(bytes([b[0] ^ 1]))
PY
python3 -m marlwindow --archive /tmp/ribbon-live --port 8063 &
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8063/api/pages/ribbon/0   # 422
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8063/api/pages/ribbon/1   # 200

# 2) 从同一演示归档重新生成备用介质
python3 -m marlwindow.demo --out /tmp/ribbon-spare

# 3) 在线换源（仅 ribbon；候选逐页冷验通过后才提升）
curl -s -X POST http://127.0.0.1:8063/api/shelves/ribbon/source \
  -H 'Content-Type: application/json' -d '{"path":"/tmp/ribbon-spare"}'

# 4) 复演环境：42 ms 冷读间隔、驻留关闭、12 个还原名额
curl -s -X POST http://127.0.0.1:8063/api/profile/publish \
  -H 'Content-Type: application/json' \
  -d '{"expected":1,"profile":{"workers":12,"queue":32,"wait_ms":1000,"read_gap_ms":42,"resident_bytes":0}}'

# 5) 接续后的 12 路读取（p95 由实收耗时统计，正文逐页核对清单摘要）
python3 -m examples.traffic repeat --clients 12 --waves 1
```

换源接口与追溯面：

- `POST /api/shelves/{卷}/source`，正文 `{"path": "<服务进程可见的归档目录>"}`；等价入口 `POST /api/source/switch`（正文带 `{"shelf":"ribbon","path":"..."}`）。可选 `expected_generation` 做条件换源，陈旧代次返回 409。
- 候选上线前必须通过：介质结构核验（`shelves.json` 版本、`.dict` 文件名即内容摘要、清单界线与压缩片互不重叠）、**目标卷清单记录与当前卷逐字段一致**（含逻辑/物理偏移、编码、字典摘要、明文 SHA-256）、字典内容按摘要归属一致，以及目标卷**每一页**按真实契约解包并核对长度与明文摘要。
- 拒绝语义：目录/清单/字典文件本身不可加载为 `400 source_medium_invalid`；清单或字典归属不符为 `409 source_identity_mismatch`（`details.reason` 为 `manifest`/`dictionary`）；任一压缩片核验失败为 `422 source_page_unverified`（`details.page` 指出坏页）。任何拒绝都不改变当前活跃来源。
- 追溯：`GET /api/shelves/{卷}` 与 `GET /api/sources` 返回每卷当前 `source_id`、接续代次、介质根目录、`shelves.json` 与该卷 `.pack` 的 SHA-256 及最近换源历史；页响应带 `X-Source-Id`、`X-Source-Generation`；`/api/events` 记录 `source_switch` 事件和每次 prepare 的来源。换源成功后该卷驻留字节同步淘汰。
- 读取在查页时即钉住当时的介质对象：换源提升新指针后，已排队或已入场的读取继续用旧介质完成，不会跨介质拼接；`mosaic`、`kiln` 的来源指针不变。

端到端复演（自动准备受损介质、好备用介质、坏片/清单不符/字典不符三类拒绝介质、在途保留与穿插流量、12 路 p95 断言）：

```bash
python3 -m examples.workflows source-switch
```

该工作流在本机复演的接续后 12 路冷读 p95 约 65–90 ms（阈值 300 ms）。值守台「在线换源」面板可选择卷、填写介质路径并查看各卷来源指纹。

## 隔离 Linux 复演

```bash
docker build -t marlwindow:local .
docker run --rm -p 127.0.0.1:8063:8063 marlwindow:local
python3 -m examples.traffic mixed
```

单独复演全部闭环操作，或把 `all` 换成某一项，例如 `publish-live`、`queue`、`residency`、`disconnect`、`source-switch`（在线换源接续与 12 路 p95 复演）。

```bash
python3 -m compileall -q marlwindow examples
python3 -m examples.workflows all
docker run --rm marlwindow:local python -m examples.workflows all
```

工作流使用独立临时样本和 HTTP 进程，涵盖清单、全页、范围、驻留、排队、发布、复原、事件、介质错误、连接中断、在线换源（坏片接替、三类不符候选拒绝、在途保留与 12 路 p95）和工作台入口。正式测试套件延后。公开接口、介质不变量及书写语义详见 `PROJECT_SPEC.md`。
