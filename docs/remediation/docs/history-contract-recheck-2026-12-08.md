# 历史游标契约复测与启用 · 2026-12-08

状态：**已执行**（用户提出"历史契约仍显示未验证"后，对部署实例做的只读复测）。
范围：`/v1/kline/history` 只读查询 5 次（3 次探测 + 2 次 strict 验证），未触碰账户、未注入故障、未使用 301606/301607 阈值探测。

## 1. 为什么它显示未验证

不是探测没做过，而是**部署没有声明**。`hub/history_contract.go` 的设计是 fail closed：

- 默认 `LB_HUB_HISTORY_CURSOR_CONTRACT=unverified` → 回显 `timezone/boundary=UNKNOWN`、`version=r0-unverified`、`strictReady=false`；
- 只有运维显式声明 `probed-2026-12-05`（该值背后有 2026-12-05 的真实探测：`upstream-probe-2026-12-05.md` P4/P5/P8）才回显已核验语义并放行 `contract=strict-v1`。

本地部署 `~/.config/longbridge-hub/hub.local.env` 此前没有这一行，所以 health 一直是 unverified。

## 2. 复测（v2.3.4 实例，RTH 盘中，全部 200）

| # | 请求 | 返回 | 判读 |
| --- | --- | --- | --- |
| P10a | `mode=offset&datetime=2026-12-07T10:30:00&count=2&forward=true` | `2026-12-07T15:30Z`、`15:31Z` | 10:30 ET（EST，UTC−5）；**锚点是首行** → inclusive |
| P10b | `mode=offset&datetime=2026-06-15T10:30:00&count=2&forward=true` | `2026-06-15T14:30Z`、`14:31Z` | 同样的"10:30"，六月为 EDT（UTC−4） → **market-local 且跟随 DST** |
| P10c | `mode=offset&datetime=2026-12-07T10:30:00&count=2&forward=false` | `15:29Z`、`15:30Z` | 反向时**锚点是末行** → 双向 inclusive |
| S1 | `contract=strict-v1&mode=offset&…&count=2&forward=true` | 200，2 行 | strict 放行；`cursor{market-local,inclusive,probed-2026-12-05,evidence=probe-2026-12-05}` |
| S2 | `contract=strict-v1&mode=date&start=2026-12-04&end=2026-12-04&count=1000` | 200，**390 行** | 与 2026-12-05 的 P3（390 行、09:30–15:59 ET、唯一步长 60s）完全一致，数据未漂移 |

反例仍拒绝：`contract=strict-v1` 缺少 `mode` → `400 INVALID_HISTORY_MODE`；非 strict 请求照旧 200。

## 3. 启用

`~/.config/longbridge-hub/hub.local.env`（备份 `hub.local.env.bak-contract-<ts>`）新增：

```sh
# 历史游标契约：由 2026-12-05 授权探测 + 2026-12-08 复测（P10a-c）确立
LB_HUB_HISTORY_CURSOR_CONTRACT=probed-2026-12-05
```

重启后 `/health`：

```json
"historyContract": {
  "declared": "probed-2026-12-05",
  "timezone": "market-local",
  "boundary": "inclusive",
  "version": "probed-2026-12-05",
  "strictReady": true,
  "evidence": "probe-2026-12-05"
}
```

## 4. 这**不**代表 H10 全部完成

声明只覆盖两个维度：游标时区语义（market-local + DST）与锚点边界（inclusive）。仍未核验：

- 跨页的**重复页/重叠页**保证（页与页之间是否有重复行、`forward` 翻页是否严格衔接）；
- `count=1000` 上限之外的翻页边界（P3 只证明单页 1000 行被封顶）；
- 半日市 × 隔夜段的组合；
- MDS 侧 Q1–Q8 契约冻结（`docs/remediation/docs/reliable-v1-contract-for-mds.md` 中 `probed-2026-12-05` 的适用范围）。

`truncated=true` 仍然只表示"返回少于请求"，不能读作"该日不完整"（P3/P6/P7 已证明空页与越界/权限在供应商响应上不可区分）。

## 5. 回滚

```sh
cp ~/.config/longbridge-hub/hub.local.env.bak-contract-<ts> ~/.config/longbridge-hub/hub.local.env
launchctl kickstart -k gui/$(id -u)/com.longbridge-hub   # 回到 unverified，strict-v1 恢复 503
```
## 6. 跨页重叠复测（H10 剩余项之一，2026-12-08 已做）

前向翻页链（`count=5`，用上一页末行的本地时间作下一页锚点）：

| 页 | 行（ET） |
| --- | --- |
| A | 09:30 … 09:34 |
| B（锚点 = A 末行 09:34） | 09:34 … 09:38 |
| C（锚点 = B 末行 09:38，`forward=false`） | 09:34 … 09:38 |

结论：

- **每个接缝恰好 1 行重复**（就是被当作锚点的那一行），页内无重复；接缝之外的步长集合 = {60s}（含锚点时为 {0, 60}）。
- 反向页返回"以锚点结尾的 5 行"，与 `boundary=inclusive` 一致。
- 顺序单调，C 页与 A/B 页的行完全一致（无身份漂移）。

对采集端的含义：**客户端按 inclusive 语义去重锚点行**即可，不需要额外补偿；这不是供应商 bug，是已声明的契约。
仍未覆盖：`count=1000` 封顶之后的翻页边界、跨日/跨会话的翻页接缝。

