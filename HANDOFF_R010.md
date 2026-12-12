# R010（run-8c5_b65t）岗位交接核对 · 接班机操作手册

场景：两位值班员可能对**同一个在线读取档位**各持一份批准；其中一人的发布响应在途中丢失，
服务端其实已经生效。到下一班，状态页的代次历史（最近 24 代）与事件轨迹（最近 256 条）
都已滚过那段记录。本批工作为垩窗增加了**不滚动的批准/发布/办结哈希台账**，并留下可直接
执行的核对命令、三轮复演证据与一条一键重跑命令。

## 1. 接班机现在就能执行的核对操作

对正在运行的值班节点（会话内曾在 `127.0.0.1:8063` 留了一个已播种“已办结”场景的
交接节点；它是后台进程、受会话时限约束，若已停止请直接用第 2 节的一条命令重跑，
或按 README 启动服务后用 `examples.handoff_audit seed` 重新播种）：

```bash
cd /workspace
python3 -m marlwindow.audit verify \
  --url http://127.0.0.1:8063 \
  --approval AP-R010-LIVE-LIN \
  --operator succ.he \
  --role successor \
  --out verify-report.json
```

把 `--approval` 换成批准文件号、`--operator` 换成要查的具体操作身份即可查任意单据。
输出逐项回答：

- **当时是否生效**：该批准 + 该身份名下是否存在成功 `publish` 记录（响应丢失不影响台账）；
- **什么时候生效**：生效代次（edition）与 UTC 时间戳、发布记录序号与 SHA-256 哈希、
  所属进程实例（与 `/api/state` 的实例一致性校验，证明没有重启换进程）；
- **这位操作员当前还能做什么**：按台账状态机给出 `read_pages / query_state /
  query_events / verify_approval / close_approval / publish_against_approval /
  restore_old_edition` 七项动作的允许与否及原因；
- **同值身份对照**：同一档位摘要的其他批准，各自归属哪个操作员、是否生效，
  防止“同值 = 我的批准成功”的误认；
- **结案单**：若已办结，给出结案单号、办结人、时间，以及它引用的发布序号/哈希/代次；
- **哈希链完整性**：拉取 `/api/audit/chain` 本地重算整条链，并校验发布实例与当前实例一致。

CLI 退出码：`0` 核对与链校验通过；`2` 命中 `--expect` 断言不符；`3` 哈希链/实例校验失败。
另有纯离线查证交回目录的命令（另一台值班机只需拷贝证据目录，不必连原节点）：

```bash
python3 -m marlwindow.audit bundle --round-dir evidence/r010-run-8c5_b65t/round-closed
```

浏览器同源工作台也新增了“接班核对 · 批准身份”面板（`/` 页面底部），
输入批准号与身份即可看到同样的结构化结论。

## 2. 一条命令重跑整套核对

```bash
cd /workspace
bash scripts/r010-verify.sh
# 等价于：python3 -m examples.handoff_audit all
```

该命令会：用确定性演示包重建同一归档；对 **待核 / 已办结 / 别人同值生效** 三轮各起一个
不重启的节点，使用**相同配置与相同的 26 档确定性历史滚动**；每轮用 4 路真实 HTTP 读取
（`mosaic/0`、`mosaic/2`、`kiln/0`、`ribbon/0`）全程陪跑，逐条收全响应并核对长度与
整页 SHA-256，滚动结束后再发 4 路新读；模拟“发布响应未到达操作员”；等待 24 代与
256 事件两个窗口都滚过原始记录后，按批准身份完成核对、办结/身份对照，并把全部记录写入
`evidence/r010-run-8c5_b65t/`，任一条断言失败即以非零退出。

最近一次实测（2026-12-12 02:15 UTC，Python 3.11.2）结果：**三轮全部通过**，
78 次在线档位变更（每轮 26），524 条陪跑读 + 12 条新读全部收全且摘要一致，
三个服务日志均无异常。

## 3. 三轮复演结论（本次证据中的具体单据）

| 轮次 | 批准文件 / 查询身份 | 当时生效 | 代次 / 生效时间 (UTC) | 结局 |
| --- | --- | --- | --- | --- |
| 待核 `round-pending` | `AP-R010-A-LIN` / `duty.lin`（丢响应者） | 是 | 代次 2 · `2026-12-12T02:15:45.043+00:00` | 保持待核，无结案单；CLI 仍证实原发布 |
| 待核同值第二人 | `AP-R010-A-ZHAO` / `duty.zhao` | 否 | 陈旧 `expected=1` → `edition_conflict` 拒入留痕 | 报告指认同值生效归 LIN |
| 办结 `round-closed` | `AP-R010-C-LIN` / `duty.lin`；接班 `succ.he` | 是 | 代次 2 · `2026-12-12T02:15:46.627+00:00` | 结案单 `CL-R010-C-LIN` @ `02:15:48.105`，四项交叉核对通过 |
| 办结同值第二人 | `AP-R010-C-ZHAO` / `duty.zhao` | 否 | `edition_conflict` | 结案单只引用 LIN 的发布 |
| 身份对照 `round-identity` | `AP-R010-X-WEI` / `duty.wei` | **否** | 本人陈旧提交被 409 拒入 | 同值生效者为 `AP-R010-X-SHEN` / `duty.shen` 代次 2 @ `02:15:42` 量级 |
| 身份对照生效方 | `AP-R010-X-SHEN` / `duty.shen` | 是 | 代次 2 | 证明“只有别人的同值批准实际生效”时身份不可混淆 |
| 在线留驻节点 | `AP-R010-LIVE-LIN` / `duty.lin`；`succ.he` 办结 | 是 | 代次 2 · `2026-12-12T02:26:45.069+00:00` | 结案单 `CL-R010-LIVE-LIN` @ `02:26:46.602`，`http://127.0.0.1:8063` 可查（会话内后台节点，时限 2 小时；失效后用第 2 节命令自启全新复演） |

每轮滚动后 `/api/state` 的可复原历史都只剩代次 **5..28**（原代次 2 已滚出 24 代窗口），
`POST /api/profile/restore {target: 2}` 明确返回 `404 unknown_edition`；
`/api/events?limit=256` 中原始批准的激活事件已消失。**三轮核对全程没有调用 restore，
也没有从旧操作直接复原**——旧档是否可复原由系统窗口判定，取证只依赖台账。
跨第 12→13 档的在途 `kiln/0` 冷读（220ms 间隔、零驻留）实测沿入场代次 15 完成，
下一挡发布到代次 16 不影响它，正文摘要正确。

## 4. 交回给另一台值班机的记录

证据根目录 `evidence/r010-run-8c5_b65t/`：

- `bundle.json` / `REPORT.md` / `config.json`：三轮汇总、相同滚动序列与运行参数；
- `round-pending/`、`round-closed/`、`round-identity/` 各含：
  - `dossier-<批准号>.json`：**批准文件 + 发布记录 + 拒入记录 + 结案单**的完整档案；
  - `chain.json`：该轮台账全量哈希链（`seq/hash/prev_hash`）；
  - `incident.json`：丢响应编排与各方提交/响应结果；
  - `changes.json`、`rolling-evidence.json`：26 档滚动、窗口滚过断言、在途旧读、读取汇总；
  - `reads-companion.jsonl`：4 路陪跑**逐条**实收状态、字节数、长度核对、摘要核对、
    入场代次与 `X-Read-Id`；`reads-fresh.json`：滚动后 4 路新读；
  - `verify-*.json`、`cli-*.stdout.txt`：HTTP 核对报告与 CLI 实测原文；
  - `round-result.json`、`server.log`（无异常）；
- `live/`：8063 留驻节点的办结轮种子证据与 `LIVE-VERIFY.txt` 在线核对原文；
- `archive/`：三轮共用的确定性备份包（只读介质）。

另一台值班机的查证路径有两条：① 对在线节点跑第 1 节的 `verify` 命令；
② 拷贝整个证据目录后跑 `marlwindow.audit bundle --round-dir <轮次目录>`，
离线重算哈希链并核对结案单 → 发布记录 → 档位摘要的引用闭环。

## 5. 实现位置与语义边界

- 新增 `marlwindow/audit.py`：`Ledger`（线程安全、只追加、SHA-256 哈希链、
  可选 `audit.jsonl` 落盘与回放）、批准登记、身份绑定的批准发布、接班办结（幂等）、
  核对报告与能力矩阵、`python3 -m marlwindow.audit verify|bundle` CLI。
- `marlwindow/routes.py`、`marlwindow/service.py`、`marlwindow/__main__.py`：
  接入 `Service.audit` 与 `--state-dir`；新接口：
  `POST /api/approvals`（201）、`POST /api/profile/publish` 携带
  `approval_id/operator/role` 时走批准台账（旧的精确两键发布语义完全不变）、
  `POST /api/approvals/{id}/close`、`GET /api/approvals/{id}`、
  `GET /api/audit/verify`、`GET /api/audit/chain`。
- 新增 `examples/handoff_audit.py`（`all` / `seed`）与 `scripts/r010-verify.sh`；
  前端新增 `web/handoff.js` 与工作台核对面板，`static.py` 登记资源。
- 既有 11 条生产工作流（`python3 -m examples.workflows all`）在改动后全部复演通过。

语义不变量：一份批准文件只能对应一次成功发布（重复使用 `409 approval_already_used`）；
批准档位五项设置必须与提交完全一致（`400 approval_tier_mismatch`）；
发布身份必须是批准载明的操作员（`403 approval_identity_mismatch`）；
办结仅限 successor 角色且必须先有成功发布，重复办结交回原单；
台账记录数不受 24/256 滚动影响，哈希链可独立验证；发布记录在响应写出前落账，
所以响应丢失不改变“当时是否生效”的可查证性。日志、驻留与策略历史仍属于当前进程，
但台账（含落盘 JSONL 与导出证据）提供跨班次、跨机器的核对凭据。
