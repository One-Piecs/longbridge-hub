package historyclient

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// CheckpointRepository must atomically save the view and cursor, and compare
// the expected cursor. A single consumer owns each repository and range.
type CheckpointRepository interface {
	Load(context.Context) (Checkpoint, bool, error)
	Save(context.Context, string, Checkpoint) error
}

var ErrSessionBudget = errors.New("revision session budget exhausted")
var errReconnect = errors.New("revision connection interrupted")

const wsPageLimit = 128
const wsMaxPages = 16

type revisionConnection interface {
	receive() (eventPage, error)
	ack(string) error
	close()
}
type revisionDial func(context.Context, Checkpoint) (revisionConnection, error)

type ConsumeStats struct {
	Sessions  int
	Pages     int // successfully acknowledged pages, including empty pages
	Snapshots int // successfully saved replacement or initial snapshots
}

// consume performs bounded, synchronous sessions. Never retry a persistence
// error: its commit outcome may be ambiguous; the next invocation reloads it.
func (c *Client) consume(ctx context.Context, repo CheckpointRepository, d storage.Dataset, want storage.Interval, maxSessions int, delay time.Duration, dial revisionDial) (ConsumeStats, error) {
	var stats ConsumeStats
	d, err := normalize(d)
	if err != nil || !validRange(want) || repo == nil || maxSessions < 1 || maxSessions > 32 || delay <= 0 || dial == nil {
		return stats, hub.ErrInvalid
	}
	if err = ctx.Err(); err != nil {
		return stats, err
	}
	prior, exists, err := repo.Load(ctx)
	if err != nil {
		return stats, err
	}
	if exists {
		if err = prior.Validate(); err != nil {
			return stats, err
		}
		if prior.Dataset != d || prior.Interval != want || len(prior.Bars) > c.maxBars {
			return stats, hub.ErrInvalid
		}
	}
	replace := func() error {
		fresh, e := c.Load(ctx, d, want)
		if e != nil {
			return e
		}
		expected := ""
		if exists {
			expected = prior.Cursor
		}
		if e = repo.Save(ctx, expected, fresh); e != nil {
			return e
		}
		prior, exists = fresh, true
		stats.Snapshots++
		return nil
	}
	if !exists {
		if err = replace(); err != nil {
			return stats, err
		}
	}
	for stats.Sessions < maxSessions {
		if err = ctx.Err(); err != nil {
			return stats, err
		}
		stats.Sessions++
		session, cancel := context.WithTimeout(ctx, 25*time.Second)
		saveFailed := false
		err = func() error {
			conn, e := dial(session, prior)
			if e != nil {
				return e
			}
			defer conn.close()
			for i := 0; i < wsMaxPages; i++ {
				if e = session.Err(); e != nil {
					return errReconnect
				}
				page, e := conn.receive()
				if e != nil {
					return e
				}
				next, _, e := c.applyPage(prior, page, wsPageLimit)
				if e != nil {
					return e
				}
				// An empty page with the exact existing cursor is already durable.
				if next.Cursor != prior.Cursor {
					if e = repo.Save(session, prior.Cursor, next); e != nil {
						saveFailed = true
						return e
					}
					prior = next
				}
				if e = session.Err(); e != nil {
					return errReconnect
				}
				if e = conn.ack(prior.Cursor); e != nil {
					return e
				}
				stats.Pages++
			}
			return errReconnect
		}()
		cancel()
		if saveFailed {
			return stats, err
		}
		if ctx.Err() != nil {
			return stats, ctx.Err()
		}
		if errors.Is(err, ErrResync) {
			if err = replace(); err != nil {
				return stats, err
			}
		} else if !errors.Is(err, errReconnect) {
			return stats, err
		}
		if stats.Sessions == maxSessions {
			break
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return stats, ctx.Err()
		case <-timer.C:
		}
		delay = min(2*time.Second, delay*2)
	}
	return stats, ErrSessionBudget
}
