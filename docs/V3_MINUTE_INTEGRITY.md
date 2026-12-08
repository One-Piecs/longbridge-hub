# V3 minute integrity development gate

The regular raw date-v1 cache and the trade-minute-v1 provisional aggregator
are different datasets. Never splice them without an explicit authority and
handoff contract. Quote updates are not executed trades.

- The durable raw writer rejects confirmed-to-unknown/provisional changes
  atomically. Stale receipts are ignored; an actual confirmed correction can
  reduce high, increase low, or reduce volume. No max/min volume clamp.
- MinuteRefreshPlan and RefreshMinuteOnce define an explicit bounded unit of
  work using the existing guarded history coalescer and a pinned calendar.
  Recheck the elapsed regular trading-day prefix; skip unknown, closed and
  half-day dates. Allow a two-minute post-close observation attempt. Existing
  verified coverage may be skipped. No bars synthesized, no finality inferred,
  no missing row deletion. No new live worker or route in this commit.
- Date-by-date SDK responses currently carry unknown finality and coverage;
  these do not certify continuous acquisition. Explicit producer authority,
  live runner lifecycle, cross-date repairs and user-visible health are
  subsequent gates. No automatic provider calls introduced here.
