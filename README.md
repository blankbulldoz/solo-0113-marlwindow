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

## 稀疏区间恢复

归档员在另一台机器重建一段逻辑地址时，用 `POST /api/recovery/{卷}` 提交绝对区间和本次允许覆盖的目标范围。服务逐页走还原闸口核验，返回可直接落盘的段（绝对地址、授权令牌、base64 正文、段摘要和整页摘要）以及一份可独立核对的恢复单，把请求区间分成 `segments`、`holes`（介质本无页）、`unverified`（页存在但核验失败，不送正文）、`unauthorized`（未授权写入）四类，不填零、不紧凑拼接。

```bash
curl -s -X POST -H 'Content-Type: application/json' \
  -d '{"shelf_interval":{"start":140000,"end":176128},"authorize":[{"start":140000,"end":147456,"token":"grant-A"}]}' \
  http://127.0.0.1:8063/api/recovery/mosaic
```

`examples.recovery` 在客户端重算恢复单摘要、逐段核对 SHA-256、确认四类清单恰好覆盖区间且令牌匹配后，才把授权段写到目标文件的绝对偏移；旧恢复单或新授权下的旧单子都会被拒绝，空洞、未核验和未授权位置保留目标旧字节。`sparse-recovery` 工作联用 16 KiB 空洞的 `mosaic` 演练跨空洞跨页界区间、坏页隔离、授权换单和 8 路 `kiln` 陪跑读。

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

工作流使用独立临时样本和 HTTP 进程，涵盖清单、全页、范围、驻留、排队、发布、复原、事件、介质错误、连接中断、稀疏恢复和工作台入口。正式测试套件延后。公开接口、介质不变量及书写语义详见 `PROJECT_SPEC.md`。
