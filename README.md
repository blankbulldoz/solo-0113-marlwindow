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

### 卷级换档（局部发布与复原）

全局策略仍是所有卷的基线：`POST /api/profile/publish` 与 `POST /api/profile/restore` 的请求体不变时走全局代次链，既有调用方无需改动。要只给某一卷换档，在同一请求体里增加 `"shelf": "mosaic"`（或改用卷路径入口 `POST /api/shelves/{卷}/profile/publish|restore`）：

```bash
# 全局旧档：冷读 140ms、驻留关闭（expected 取 /api/state 的 gate.edition）
curl -s -X POST http://127.0.0.1:8063/api/profile/publish -H 'Content-Type: application/json' \
  -d '{"expected":1,"profile":{"workers":4,"queue":32,"wait_ms":1000,"read_gap_ms":140,"resident_bytes":0}}'
# 只把 mosaic 切到 0ms；首次局部发布的 expected 用当前全局代次（上一步响应的 edition=2）
curl -s -X POST http://127.0.0.1:8063/api/profile/publish -H 'Content-Type: application/json' \
  -d '{"expected":2,"shelf":"mosaic","profile":{"workers":4,"queue":32,"wait_ms":1000,"read_gap_ms":0,"resident_bytes":0}}'
# 核对两卷各自的有效档位；页响应头 X-Edition / X-Policy-Scope 是本次入场实际使用的代次与作用域
curl -s http://127.0.0.1:8063/api/state | python3 -m json.tool
curl -s http://127.0.0.1:8063/api/shelves/mosaic/profile
```

每个卷有独立的代次链与乐观期望：局部发布/复原只推进该卷代次，全局发布只推进全局链；未局部换档的卷动态继承全局当前档。因此另一值班员的全局新档不会让该卷的旧观察失效，而真正陈旧的卷期望仍返回 `409 edition_conflict`，未知卷历史返回 `404 unknown_edition`。复原始终以新代次生效；已入场读取冻结入场时的档位快照，后续发布/复原不影响在途交付。`/api/state` 的 `gate.shelves`、`GET /api/shelves/{卷}/profile` 与卷详情中的 `policy` 共同暴露每卷的作用域（`global`/`shelf`）、生效代次、完整档位和最近 24 代历史；读取事件记录 `scope` 与该卷代次。`python3 -m examples.workflows shelf-shift` 用一次性临时节点复演完整闭环（140ms 双卷等待、mosaic 切 0 后 p95≤45ms、ribbon 冷读≥120ms、全局新档后的冲突与合法复原、旧档在途请求跨越两次发布两次复原）。

## 隔离 Linux 复演

```bash
docker build -t marlwindow:local .
docker run --rm -p 127.0.0.1:8063:8063 marlwindow:local
python3 -m examples.traffic mixed
```

单独复演全部闭环操作，或把 `all` 换成某一项，例如 `publish-live`、`queue`、`residency`、`disconnect`、`shelf-shift`。

```bash
python3 -m compileall -q marlwindow examples
python3 -m examples.workflows all
docker run --rm marlwindow:local python -m examples.workflows all
```

工作流使用独立临时样本和 HTTP 进程，涵盖清单、全页、范围、驻留、排队、发布、复原、卷级局部换档、事件、介质错误、连接中断和工作台入口。正式测试套件延后。公开接口、介质不变量及书写语义详见 `PROJECT_SPEC.md`。
