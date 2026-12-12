# r010 / run-8c5_b65t 岗位交接核对 · 复演报告

- 运行时间（UTC）：2026-12-12T02:15:44.994+00:00 → 2026-12-12T02:15:49.219+00:00
- Python：3.11.2；工作区：`/workspace`
- 相同配置：确定性备份包（mosaic/kiln/ribbon，25 页）+ 默认起始策略 workers=4/queue=32/wait_ms=1000/read_gap_ms=0/resident=4MiB
- 相同历史滚动：每轮 26 档确定性变更（序列见 `config.json` 与各轮 `changes.json`），4 路真实读取陪跑
- 台账为只追加 SHA-256 哈希链，不随 24 代 / 256 条窗口滚动；核对通道只读，未使用 restore 复原旧档

## 三轮结论

| 轮次 | 批准文件 / 身份 | 当时生效 | 代次 / 时间(UTC) | 办结 | 关键证据 |
| --- | --- | --- | --- | --- | --- |
| pending | `AP-R010-A-LIN` / `duty.lin` | 是 | 2 / 2026-12-12T02:15:45.043+00:00 | 否（保持待核） | `round-pending/round-result.json` |
| closed | `AP-R010-C-LIN` / `duty.lin` | 是 | 2 / 2026-12-12T02:15:46.627+00:00 | 是 CL-R010-C-LIN | `round-closed/round-result.json` |
| identity | `AP-R010-X-WEI` / `duty.wei` | 否（同值生效者：duty.shen 代次 2） | 对照代次 2 | 否 | `round-identity/verify-duty-wei.json` |

## 给接班机的实际核对操作（对在线节点）

```bash
python3 -m marlwindow.audit verify \
  --url http://127.0.0.1:8063 \
  --approval <批准文件号> --operator <具体操作身份> \
  --role successor --out verify-report.json
```

输出包含：当时是否生效、生效代次与 UTC 时间、发布/结案记录哈希、同值批准的身份归属、该身份当前可用动作，以及哈希链完整性与实例一致性。

## 一条命令重跑全部核对

```bash
bash scripts/r010-verify.sh
# 等价于：python3 -m examples.handoff_audit all
```

## 另一台值班机离线查证交回记录

```bash
python3 -m marlwindow.audit bundle --round-dir evidence/r010-run-8c5_b65t/round-closed
```

## 证据目录

- `round-pending/`：`dossier-*.json`（批准+发布+拒入+结案档案）、`chain.json`（哈希链）、`incident.json`（丢响应编排）、`changes.json`（26 档滚动）、`rolling-evidence.json`（窗口滚动断言、在途旧读、读取汇总）、`reads-companion.jsonl`（4 路逐条实收核对）、`reads-fresh.json`（滚动后新读）、`verify-*.json`、`cli-*.stdout.txt`、`round-result.json`、`server.log`
- `round-closed/`：`dossier-*.json`（批准+发布+拒入+结案档案）、`chain.json`（哈希链）、`incident.json`（丢响应编排）、`changes.json`（26 档滚动）、`rolling-evidence.json`（窗口滚动断言、在途旧读、读取汇总）、`reads-companion.jsonl`（4 路逐条实收核对）、`reads-fresh.json`（滚动后新读）、`verify-*.json`、`cli-*.stdout.txt`、`round-result.json`、`server.log`
- `round-identity/`：`dossier-*.json`（批准+发布+拒入+结案档案）、`chain.json`（哈希链）、`incident.json`（丢响应编排）、`changes.json`（26 档滚动）、`rolling-evidence.json`（窗口滚动断言、在途旧读、读取汇总）、`reads-companion.jsonl`（4 路逐条实收核对）、`reads-fresh.json`（滚动后新读）、`verify-*.json`、`cli-*.stdout.txt`、`round-result.json`、`server.log`

## 复演自带的硬性断言

1. 每轮 26 次变更后当前代次 = 原发布代次 + 26，原代次滚出 24 代窗口，`restore target=原代次` 返回 `unknown_edition`；
2. 256 条事件窗口中原始批准激活事件已消失，而台账按批准身份仍能查到发布；
3. 4 路陪跑与 4 路新读全部 200、长度等于清单页大小、SHA-256 等于清单摘要；
4. 跨第 12→13 档的在途 kiln/0 读取沿用入场代次且摘要正确；
5. pending 轮无结案单仍可证实原发布；closed 轮结案单与链上发布记录序号/哈希/代次/档位摘要四项一致；identity 轮未生效身份不会被同值别人的发布冒充。
