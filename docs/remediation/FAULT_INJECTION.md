# 故障注入测试 · J01–J24

状态全部 NOT RUN。每次使用独立 Mock 实例、合成数据、可控时钟、有限 deadline。下表 J 属 Hub 整改包，F 属 MDS v1.2，不替代后者。

| ID | 注入条件 | 必须断言与恢复 | 对应 |
|---|---|---|---|
| J01 | 最后一根15:59无后续成交，fake clock 到16:00+grace | 已存在尾根恰一次确认，observedAt真实，不生成无成交bar | H01/T01/F01 |
| J02 | 13:00提前收市、空分钟、session切换 | 不跨桶、不造价；未知日历 gap | H01/T01/F01 |
| J03 | pushCh容量1、冻结worker、注入多笔trade | drop计数、incident latch 独立于满队列，gap或断开 | H02/T02/F02 |
| J04 | 日历服务阻塞/上游包丢失但390行俱全 | push worker 不等待网络，脏区间内容复核 | H02/T02/F02 |
| J05 | 下游send queue满、socket Send返回错误 | 可靠关键帧明确失败，慢客户端隔离 | H03/T03/F03 |
| J06 | 大 snapshot 超字节上限，pong 与慢订阅 | 有界失败、读循环持续处理pong、不吞ACK | H03/T03/F03 |
| J07 | 上游断3分钟、首次resubscribe失败 | DEGRADED、不标READY，有限重试及新epoch | H04/T04/F04 |
| J08 | 重订阅中并发取消/升级 | generation校验，不能复活已取消订阅，wire顺序正确 | H04/T04/F04 |
| J09 | 下游重连/Hub重启、旧帧延迟到达 | 新connectionId/epoch，旧帧隔离，持久锚点修复 | H04/T05/F05,F21 |
| J10 | event-time乱序、同价同量同秒合法成交、重放有ID/无ID | 正确OHLCV或gap，不错误去重/双计 | H05,H15/T06/F07 |
| J11 | confirmed后迟到及超出grace窗口 | revision单调，过期不可修复则gap；MDS VERIFIED优先 | H05/T06/F07,F15 |
| J12 | A intraday/B all升级及跨时段乱序、未知session | snapshot/delta过滤，ring稳定排序、unknown隔离 | H06,H15/T07/F08 |
| J13 | seed返回旧值，push先到，snapshot无final | 不覆盖更高revision，未知行只预热 | H07,H08/T08/F09 |
| J14 | seed/逐笔成交重叠无切点、staging溢出 | 不盲加量；gap/断开；新barrier恢复 | H08/T08/F09 |
| J15 | offset包含/排除边界、重复页、DST与时区偏移 | 严格契约/真实探测；MDS不静默漏页 | H09,H10/T09/F10 |
| J16 | nil packet、decode失败、空页/短页、权限/非法参数 | 明确错误/UNKNOWN；不宣称COMPLETE | H09/T10/F10 |
| J17 | 日历过期、刷新连续失败、now跨覆盖范围 | 异步退避、unknown、不阻塞push | H11/T11/F11 |
| J18 | 夜盘跨自然日、HK午休、提前收市、volume-only | 未验收时段隔离，不跨边界、不造OHLC | H11,H15/T11/F08,F11 |
| J19 | 20并发历史请求、控制面订阅/恢复 | 实际wire计数合规、队列/并发有界、控制面可执行 | H12,H14/T12/F14 |
| J20 | 301606/301607、429、重启或全局退避 | 无重试风暴/额度绕行、guard可见、clean cache可读 | H12,H14/T14/F12 |
| J21 | singleflight leader取消、waiter取消、高优先级后到 | 活跃waiter正常，最后退出取消，queued提升，无泄漏 | H13/T13/F13 |
| J22 | reliable缺能力、错误scope、commit不一致 | fail closed、不自动Legacy、历史独立 | H03,H04/T05/F19 |
| J23 | 同seq重复/冲突、跳号、过滤及跨epoch | 同payload幂等，冲突gap，过滤前不分配序号，旧帧隔离 | H03,H04/T05/F20,F21 |
| J24 | 已VERIFIED后实时修订；复核中再污染、数据库崩溃、快照发布竞态 | MDS旧修复仅解除目标ID/version，旧hash不变，strict拒绝 | T15,T16/F06,F15,F16,F17,F18 |

Legacy 静默丢包不可观测场景 F22 以 J03/J04 的 Mock 事件流另跑一次 Legacy 客户端：即使 health=ok、390行完整，MDS 仍保持会话待复核，直到历史内容对账。所有真实测试须授权，禁止对生产 Longbridge 主动耗尽额度或进行破坏性压力注入。
