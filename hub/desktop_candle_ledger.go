package hub

import (
	"crypto/sha256"
	"encoding/json"
)

const candleBatchLedgerLimit = 128

// The packet sequence identifies a replay candidate, not an exchange
// execution ID. Sequence jumps do not prove missing trades. Conflicting
// replays or unrecognized older packets invalidate this display generation.
type candleBatchLedger struct {
	highest int64
	digests map[int64][32]byte
	order   []int64
}

func (l *candleBatchLedger) accept(batch TradeBatch) (bool, error) {
	if batch.Sequence <= 0 || len(batch.Trades) == 0 || len(batch.Trades) > MaxBatchTrades {
		return false, ErrInvalid
	}
	raw, err := json.Marshal(batch.Trades)
	if err != nil {
		return false, ErrInvalid
	}
	digest := sha256.Sum256(raw)
	if old, ok := l.digests[batch.Sequence]; ok {
		if old != digest {
			return false, ErrTradeInterrupted
		}
		return true, nil
	}
	if batch.Sequence <= l.highest {
		return false, ErrTradeInterrupted
	}
	if l.digests == nil {
		l.digests = make(map[int64][32]byte)
	}
	if len(l.order) == candleBatchLedgerLimit {
		delete(l.digests, l.order[0])
		copy(l.order, l.order[1:])
		l.order = l.order[:len(l.order)-1]
	}
	l.highest = batch.Sequence
	l.digests[batch.Sequence] = digest
	l.order = append(l.order, batch.Sequence)
	return false, nil
}
