# 追溯矩阵 · T01–T16 / J01–J24 → 现有测试

本表把 `TESTS.md` 的 T 验收矩阵与 `FAULT_INJECTION.md` 的 J 故障注入逐条映射到仓库里**实际存在且通过**的测试。状态定义：

- **本地完成**：有可重复执行的 Mock/单元测试覆盖该条的断言，且完整套件通过。
- **部分**：本地可验证的断言已覆盖，剩余断言依赖真实上游或 MDS 侧。
- **BLOCKED**：需要真实协议探测、供应商契约、MDS 联调或显式授权，本仓库不做。

状态只描述 Mock/单元证据。任何条目都不因本表而成为生产门禁（G-H/G-S/G-L/G-R/G-O）的 PASS。

## 1. T01–T16

| ID | 现有测试 | 状态 | 备注 |
|---|---|---|---|
| T01 | `TestFinalizeDueTailAndHalfDay`、`TestFinalizeDueShortTailAndLunchBreak`、`TestFinalizeDueDoesNotConfirmUnknownOrIncompleteBars`、`TestPushWorkerPublishesClockDrivenFinalization`、`TestVolumeOnlyWaitsForPriceAndDoesNotConfirm`、`TestUndatableBarIsNotConfirmed` | 本地完成 | fake clock 驱动、尾根恰一次确认、无成交不造 bar、提前收市与午休不跨桶 |
| T02 | `TestOverflowLeavesAuditableEvidence`、`TestOverflowLatchConsumedWithoutPushQueueCapacity`、`TestInvalidationReportsBoundedGap`、`TestOverflowInvalidatesOnlyDroppedSymbols`、`TestOverflowSamplesBoundedFallsBackToGlobal` | 部分 | 丢包计数、独立 latch、有界 gap、保留行标 ambiguous 已覆盖；「390 行俱全但内容错误」的对账属 MDS |
| T03 | `TestStalledClientIsolationKeepsHealthyClientWhole`、`TestReliableFrameUnderBackpressureAnnouncesGapAndCloses`、`TestProvisionalFrameUnderBackpressureIsCountedNotFatal`、`TestCommandQueueByteBudgetClosesClient`、`TestCommandQueueOverflowClosesClient`、`TestControlFramesDrainBeforeMarketData`、`TestClientPingAnsweredWhileSubscribeInFlight` | 本地完成 | 慢客户端隔离与可靠帧 gap+1013 已覆盖；背压由 socket 替身注入，不是真实 TCP 缓冲 |
| T04 | `TestReconnectRecoveryReachesReadyAndAdvancesEpoch`、`TestResubscribeFailureStaysDegraded`、`TestStaleEpochPacketsQuarantinedUntilReady`、`TestCancelledSubscriptionIsNotResurrectedByRecoveryRound`、`TestRecoveryRoundWithoutCancelDoesNotRevert` | 部分 | 恢复状态机、有界重试、new epoch、取消不复活已覆盖；3 分钟真实断线与供应商世代标识 BLOCKED |
| T05 | `TestReliable*`（序号/watermark/epoch 部分） | 部分（Hub 侧序号、watermark、ACK→snapshot→delta 顺序已具备；MDS 持久锚点与双方联调 BLOCKED） | 需要 reliable-v1 连接序号、connectionId 与 MDS 持久锚点 |
| T06 | `TestIndistinguishableTradesRaiseAmbiguityWithoutClaimingDeduplication`、`TestLateTradeOnConfirmedBarEmitsRevision`、`TestLateTradeForEarlierBarProducesRevision`、`TestLateTradeOutsideWindowReportsBoundedGap`、`TestTradeFingerprintCapacityFailsClosed`、`TestTradePriceUsesEventTimeWithinBar`、`TestFinalizeDueRolloverWaitsAndLateTradeReportsAmbiguity` | 部分 | 乱序/同价同量/迟到修订/窗口外 gap 已覆盖；稳定成交 ID 与供应商成交分类 BLOCKED |
| T07 | `TestCandleRequestedSessionFiltersSnapshotAndPush`、`TestUnsubscribeResubscribeKeepsRequestedSessionFilter`、`TestCanceledSessionUpgradeKeepsIntradayFilter`、`TestEpochChangePreservesRequestedSessionFilter` | 本地完成 | 两种订阅顺序、退订重订阅、取消升级、重连后过滤均断言 intraday 客户端收不到非 RTH 行 |
| T08 | `TestCandleBootstrapPublishesAckSnapshotThenDelta`、`TestCandleBootstrapRejectsUncertainSnapshot`、`TestUncertainUpgradeNotifiesExistingAndNewSubscribers`、`TestBootstrapOverlapDoesNotSumVolume`、`TestBootstrapDistinctIdentitiesKeepOwnVolume`、`TestSnapshotDoesNotDiscardUnrepresentedOrConfirmedDelta`、`TestSeedOverlapAndLateTradeRequireReconciliation`、`TestLiveCacheKeepsNewerRevisionForSameBar`、`TestLiveCacheConflictingConfirmedRevisionStopsSeries` | 部分 | 有界 staging、冲突即 fail closed、不双计成交、不覆盖更高 revision 已覆盖；序号型 watermark BLOCKED |
| T09 | 真实 date 页 390 行（`upstream-probe-2026-12-05.md` P3）、strict 实跑（P11）、`TestStrictHistoryModeServedWithProbedDeclaration`、`TestHistoryRouteReportsPageMetadata`、`TestHistoryRouteReportsCursorContract`、`TestHistoryCursorContractStaysUnknown`、`TestHistoryRouteRejectsOutOfRangeCursor`、`TestHistoryCursorRejectsOutOfRangeClock`、`TestHistoryCursorReportsDroppedSeconds`、`TestValidateHistoryModeRejectsAmbiguousRequests`、`TestHistoryRouteRejectsUnknownMode`、`TestHistoryPageMetadataIsSelfConsistent` | 部分 | 参数校验与单页 metadata 自洽性已覆盖；真实 count1/2/1000 分页、DST、包含边界 BLOCKED |
| T10 | `TestStrictContractRejectionNamesUnverifiedDimensions`、`TestUnsupportedContractsFailClosed`、`TestHistoryPageMetadataIsSelfConsistent`；真实休市日空页（`upstream-probe-2026-12-05.md` P6） | 本地完成 | nil packet、decode 失败、空页/短页、越界参数都有明确错误或不判 COMPLETE；实测休市日返回 200+0 行且无原因，故空页不能当完整性证据 |
| T11 | `TestFinalizeDueTailAndHalfDay`、`TestFinalizeDueShortTailAndLunchBreak`、`TestOvernightSynthesisPublishesBarsWhenEnabled`、`TestOvernightBusinessDayRollsForward`、`TestOvernightBarFinalizesAtMidnight`、`TestOvernightTradeIsQuarantinedNotPoisoned`、`TestUnknownTradeSessionStillInvalidates`、`TestUnmappedSessionInGlobalWindowIsQuarantined`、`TestUSSessionsMatch235Schedule`、`TestExpiredCalendarBlocksConfirmation`、`TestCalendarCoverageExpiryAndMarketDates`、`TestCalendarSkipReasonCategories`、`TestCalendarSkipEventHasBoundedGap`、`TestUnknownSessionNeverConfirmed`、`TestUnpricedBucketIsPublishedAsAmbiguousWhenItEnds` | 部分 | 过期 UNKNOWN、午休、提前收市、夜盘隔离、volume-only 已覆盖；供应商日历完整性与夜盘业务日契约 BLOCKED |
| T12 | `TestPressureHistoryBurstStaysWithinBudget`、`TestPressureHistoryBurstKeepsLiveTrafficServed`、`TestHistoryConcurrencyDefaultsToOne`、`TestHistoryCapDoesNotHeadBlockQueue`、`TestControlAdmissionWithHistorySlotSaturated`、`TestRateLimiterRecordsDispatchWaitPerClass`、`TestEachWsDoConsumesOneWireToken`、`TestHistoryWireCommandsUseSeparateBudget`、`TestControlWireCommandsUseSeparateBudget`、`TestWireRequestCountTracksEveryWireCommand` | 部分 | wire 命令组计数、历史/控制额度与并发隔离、等待时间度量已覆盖；20 并发历史压力基线与资源峰值 NOT RUN |
| T13 | `TestSingleflightNoLeakAcrossManyRounds`、`TestSharedQueuedRequestPromotesForHighPriorityWaiter`、`TestHighPriorityJoinDoesNotRestartRunningRequest`、`TestSingleflightCancelsSharedTaskAfterLastWaiter`、`TestSingleflightPanicReleasesWaiters`、`TestSingleflightDeduplicatesConcurrentCalls`、`TestPriorityPromotionBeforeTaskEntersQueue` | 本地完成 | leader 取消、最后 waiter 退出、排队提升、无泄漏（200 轮）均断言 |
| T14 | `TestPressureHistoryBurstKeepsLiveTrafficServed`、`TestPriorityRateLimiterQueueOverflowAnd301606Backoff`、`TestReservedControlStillHonorsBackoff`、`TestControlReserveBoundedAndReleasedOnCancel`、`TestHealthDeclaresHistoryGuardIsProcessLocal`、`TestPriorityRateLimiterRecoversTaskPanic` | 部分 | 301606 退避、429 队列满、guard 可见性与「进程内、重启语义 UNKNOWN」已覆盖；真实额度数值与重启后 guard BLOCKED |
| T15 | — | BLOCKED | 需要 MDS VERIFIED 状态与可靠帧序列 |
| T16 | — | BLOCKED | MDS 侧事务与快照发布 |

## 2. J01–J24

| ID | Hub 侧测试 | 状态 |
|---|---|---|
| J01 | T01 组 | 本地完成 |
| J02 | T01/T11 组（提前收市、午休、未知日历） | 本地完成 |
| J03 | `TestOverflowLeavesAuditableEvidence` 等 T02 组 | 本地完成 |
| J04 | `TestPushProcessingDoesNotWaitForCalendarRequest`、`TestCalendarRefreshDeduplicatesAndStopsOnClose` | 部分（脏区间内容复核属 MDS F02） |
| J05 | T03 组 | 本地完成 |
| J06 | `TestCommandQueueByteBudgetClosesClient`、`TestClientPingAnsweredWhileSubscribeInFlight`、`TestControlFramesDrainBeforeMarketData` | 部分（真实大 snapshot 字节背压未注入） |
| J07 | `TestReconnectRecoveryReachesReadyAndAdvancesEpoch`、`TestResubscribeFailureStaysDegraded` | 部分（未模拟 3 分钟墙钟断线） |
| J08 | `TestCancelledSubscriptionIsNotResurrectedByRecoveryRound`、`TestCanceledStartedSubscribeKeepsSymbolOrder`、`TestCanceledStartedSubscribeSuccessRollsBackBeforeNext` | 本地完成 |
| J09 | `TestStaleEpochPacketsQuarantinedUntilReady`、`TestEpochChangeDropsLiveCachesAndAnnouncesGap`、`TestEpochChangeDropsBufferedCandleFrames` | 部分（connectionId 与持久锚点 BLOCKED） |
| J10 | `TestIndistinguishableTradesRaiseAmbiguityWithoutClaimingDeduplication`、`TestTradeFingerprintCapacityFailsClosed` | 部分（重放 ID BLOCKED） |
| J11 | `TestLateTradeOnConfirmedBarEmitsRevision`、`TestLateTradeOutsideWindowReportsBoundedGap` | 部分（MDS VERIFIED 优先属 MDS） |
| J12 | `TestCandleRequestedSessionFiltersSnapshotAndPush`、`TestOvernightTradeIsQuarantinedNotPoisoned`、`TestUnknownTradeSessionStillInvalidates`、`TestUnmappedSessionInGlobalWindowIsQuarantined`、`TestUSSessionsMatch235Schedule`、`TestCandleSeriesKeepsCrossSessionOrderAndTailIndexes` | 本地完成 |
| J13 | `TestSnapshotDoesNotDiscardUnrepresentedOrConfirmedDelta`、`TestLiveCacheKeepsNewerRevisionForSameBar`、`TestCandleBootstrapRejectsUncertainSnapshot` | 本地完成 |
| J14 | `TestBootstrapOverlapDoesNotSumVolume`、`TestBootstrapDistinctIdentitiesKeepOwnVolume`、`TestCandleBootstrapRejectsUncertainSnapshot` | 部分（新 barrier 恢复 BLOCKED） |
| J15 | 真实探测 P4/P5/P8/P11 + `TestStrictHistoryMode*`、`TestLoadConfigHistoryCursorContract` | 部分（时区/边界已实测并可声明、strict 已实跑；重复页/重叠页保证仍 BLOCKED） |
| J16 | `TestLegacyFramesMatchGoldenFixture`、`TestLegacySnapshotRowsKeepMinimalFields`、`TestUnsupportedContractsFailClosed`、`TestStrictHistoryModeStaysClosedWithoutProbedDeclaration`、`TestStrictHistoryModeRejectsAmbiguousParameters`、`TestHistoryPageMetadataIsSelfConsistent` | 本地完成 |
| J17 | `TestExpiredCalendarBlocksConfirmation`、`TestFailedCalendarRefreshIsThrottled`、`TestCalendarCoverageExpiryAndMarketDates`、真实日历形状（P12/P14） | 本地完成 |
| J18 | `TestOvernightTradeIsQuarantinedNotPoisoned`、`TestUnknownTradeSessionStillInvalidates`、`TestUnmappedSessionInGlobalWindowIsQuarantined`、`TestUSSessionsMatch235Schedule`、`TestFinalizeDueShortTailAndLunchBreak`、`TestHalfTradingDayCountsAsTradingDay`、`TestUnpricedBucketIsPublishedAsAmbiguousWhenItEnds`、真实 HK/CN 行数（P14/P15） | 部分（夜盘业务日契约 BLOCKED；午休/半日/收盘竞价已用真实数据印证） |
| J19 | `TestPressureHistoryBurstStaysWithinBudget`、`TestPressureHistoryBurstKeepsLiveTrafficServed`、`TestControlAdmissionWithHistorySlotSaturated`、`TestRateLimiterRecordsDispatchWaitPerClass` | 部分（Mock 基线已跑并记录；冻结生产 p95/p99 门限仍需双方确认） |
| J20 | `TestPriorityRateLimiterQueueOverflowAnd301606Backoff`、`TestReservedControlStillHonorsBackoff`、`TestHistoryWireCommandsUseSeparateBudget`、`TestHealthDeclaresHistoryGuardIsProcessLocal` | 部分（重启后 guard BLOCKED） |
| J21 | T13 组 | 本地完成 |
| J22 | `TestReliableCapabilitiesIsFirstFrame`、`TestReliableSubscriptionRecoveredFrame`、`TestReliableEpochChangeSendsGapThenCloses`、`TestUnsupportedStreamProtocolRejected` | 部分（能力协商含恢复态、未实现能力不声明、READY 恢复帧、epoch 变化 gap+关旧连接已落地；缺能力的下游 fail-closed 行为属 MDS 侧） |
| J23 | 上述 reliable 组 + `TestReliableInvalidationGapCarriesRange`、`TestLegacyInvalidationKeepsErrorFrame` | 部分（连续序号、keepalive 不占号、耗尽即关闭、watermark 即自身序号、跨 epoch 关连接、gap 区间可定界已落地；同 seq 不同 payload 的下游判定属 MDS） |
| J24 | — | BLOCKED（MDS 侧） |

## 3. 汇总

- 本地完成：T01、T03、T07、T10、T13；J01、J02、J03、J05、J08、J12、J13、J16、J17、J21。
- 部分（本地断言已覆盖，剩余依赖真实上游或 MDS）：T02、T04、T06、T08、T09、T11、T12、T14；J04、J06、J07、J09、J10、J11、J14、J18、J19、J20。
- BLOCKED：T05、T15、T16；J22、J23、J24。
- 真实上游证据：`upstream-probe-2026-12-05.md`（P1–P15：连接、US/HK/CN 日历与历史单页、游标时区/边界、休市空页、实时订阅帧形状、额度记账，共 26 次 vendor 命令，五段探针会话）。
- `F22`（Legacy 变体）可复用 J03/J04 的 Mock 事件流，但「390 行完整仍保持待复核」的判定属 MDS。

复现命令：

```sh
GOCACHE=/tmp/longbridge-hub-go-cache GOPROXY=off \
  go test -modfile=/tmp/longbridge-hub-test.mod ./... -count=1
GOCACHE=/tmp/longbridge-hub-go-cache GOPROXY=off \
  go test -race -modfile=/tmp/longbridge-hub-test.mod ./... -count=1
```

`go.mod` 已固定 `google.golang.org/protobuf v1.36.12`，探针二进制就是按该依赖构建的；`/tmp/longbridge-hub-test.mod` 只是同版本的测试 modfile，用于在 `GOPROXY=off` 下离线跑测试。仍未做的是发布侧的 `go mod verify` / vendor / CI 跨平台校验。
