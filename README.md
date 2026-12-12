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

## 隔离 Linux 复演

```bash
docker build -t marlwindow:local .
docker run --rm -p 127.0.0.1:8063:8063 marlwindow:local
python3 -m examples.traffic mixed
```

单独复演全部闭环操作，或把 `all` 换成某一项，例如 `publish-live`、`queue`、`residency`、`disconnect`。

```bash
python3 -m compileall -q marlwindow examples
python3 -m examples.workflows all
docker run --rm marlwindow:local python -m examples.workflows all
```

工作流使用独立临时样本和 HTTP 进程，涵盖清单、全页、范围、驻留、排队、发布、复原、事件、介质错误、连接中断和工作台入口。正式测试套件延后。公开接口、介质不变量及书写语义详见 `PROJECT_SPEC.md`。

## 岗位交接核对（r010）

针对“两位值班员批准同一在线档位、一人未收到发布响应、下一班历史已滚动”的交接场景，服务新增只追加、SHA-256 哈希链连接的批准/发布/办结台账（不受 24 代与 256 条事件窗口影响）。接班机按批准文件号和操作身份核对当时是否生效、生效时间与当前可执行动作：

```bash
python3 -m marlwindow.audit verify --url http://127.0.0.1:8063 \
  --approval <批准文件号> --operator <操作身份> --role successor
```

一条命令重跑“待核 / 已办结 / 别人同值生效”三轮复演（相同配置与 26 档滚动、4 路真实读取陪跑并核对全部摘要，产出 `evidence/r010-run-8c5_b65t/` 证据包）：

```bash
bash scripts/r010-verify.sh
```

完整操作手册、接口与实测单据见 `HANDOFF_R010.md`；离线查证交回记录用 `python3 -m marlwindow.audit bundle --round-dir evidence/r010-run-8c5_b65t/round-closed`。
