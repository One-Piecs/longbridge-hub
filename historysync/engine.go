// Package historysync fills missing history ranges through an explicit page contract.
package historysync

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var (
	ErrBusy        = errors.New("history sync queue full")
	ErrPageBudget  = errors.New("history sync page budget exhausted")
	ErrInvalidPage = errors.New("invalid history page")
)

type Repository interface {
	Coverage(context.Context, storage.Dataset, storage.Interval) ([]storage.CoverageRange, error)
	PutHistory(context.Context, storage.Dataset, []storage.Observation, storage.CoverageRange) (int64, error)
}

// Page describes an explicit, contiguous prefix of the requested interval.
// The source must prove verified coverage independently of row counts. Unknown
// or gap evidence may advance this attempt, but never establishes a cache hit.
type Page struct {
	Dataset  storage.Dataset
	Coverage storage.CoverageRange
	Bars     []storage.Observation
}

type Source interface {
	FetchPage(context.Context, storage.Dataset, storage.Interval, int) (Page, error)
}

type Config struct {
	PageSize   int // maximum bars per upstream page, 1..1000
	MaxPages   int // maximum source page calls per Fill, 1..1000
	MaxPending int // active plus waiting Fill calls, 1..1024
}

// Engine is owned once per repository. The initial implementation deliberately
// serializes all fills: waiting calls replan from committed coverage, so verified
// overlapping requests do not fetch again. A future scheduler may shard by key.
type Engine struct {
	repo      Repository
	source    Source
	cfg       Config
	admission chan struct{}
	lane      chan struct{}
	now       func() time.Time
}

func New(repo Repository, source Source, cfg Config) (*Engine, error) {
	if repo == nil || source == nil || cfg.PageSize < 1 || cfg.PageSize > 1000 || cfg.MaxPages < 1 || cfg.MaxPages > 1000 || cfg.MaxPending < 1 || cfg.MaxPending > 1024 {
		return nil, hub.ErrInvalid
	}
	return &Engine{repo: repo, source: source, cfg: cfg, admission: make(chan struct{}, cfg.MaxPending), lane: make(chan struct{}, 1), now: time.Now}, nil
}

// Plan reads current coverage; it makes no upstream calls.
func (e *Engine) Plan(ctx context.Context, d storage.Dataset, want storage.Interval) ([]storage.Interval, error) {
	if _, err := d.Key(); err != nil {
		return nil, err
	}
	if _, err := storage.MissingRanges(want, nil); err != nil {
		return nil, err
	}
	ranges, err := e.repo.Coverage(ctx, d, want)
	if err != nil {
		return nil, err
	}
	return storage.MissingRanges(want, ranges)
}

type Result struct {
	Pages          int                // successfully committed pages, including evidence-only pages
	Missing        []storage.Interval // nil on errors other than page-budget exhaustion
	Complete       bool               // current coverage only; not a pinned snapshot or freshness claim
	RefreshPending []storage.Interval // nil unless explicit age policy evaluated
}

// Fill is synchronous and cancellable. Each accepted page is atomic; earlier
// pages survive a later failure. A caller retry resumes from durable coverage.
func (e *Engine) Fill(ctx context.Context, d storage.Dataset, want storage.Interval) (Result, error) {
	return e.FillWithMaxAge(ctx, d, want, 0)
}

// FillWithMaxAge optionally reuses recently fetched unknown ranges. It never
// treats them as verified; zero retains the original strict sync behavior.
func (e *Engine) FillWithMaxAge(ctx context.Context, d storage.Dataset, want storage.Interval, maxAge time.Duration) (Result, error) {
	var result Result
	if maxAge < 0 || maxAge > 24*time.Hour {
		return result, hub.ErrInvalid
	}
	key, err := d.Key()
	if err != nil {
		return result, err
	}
	if _, err = storage.MissingRanges(want, nil); err != nil {
		return result, err
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	select {
	case e.admission <- struct{}{}:
		defer func() { <-e.admission }()
	default:
		return result, ErrBusy
	}
	select {
	case e.lane <- struct{}{}:
		defer func() { <-e.lane }()
	case <-ctx.Done():
		return result, ctx.Err()
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	ranges, err := e.repo.Coverage(ctx, d, want)
	if err != nil {
		return result, err
	}
	missing, err := storage.RefreshRanges(want, ranges, e.now(), maxAge)
	if err != nil {
		return result, err
	}
	finish := func(cause error) (Result, error) {
		ranges, err := e.repo.Coverage(ctx, d, want)
		if err != nil {
			return result, errors.Join(cause, err)
		}
		remaining, err := storage.MissingRanges(want, ranges)
		if err != nil {
			return result, errors.Join(cause, err)
		}
		result.Missing = remaining
		result.Complete = len(remaining) == 0
		if maxAge > 0 {
			result.RefreshPending, err = storage.RefreshRanges(want, ranges, e.now(), maxAge)
			if err != nil {
				return result, errors.Join(cause, err)
			}
		}
		return result, cause
	}
	for _, gap := range missing {
		for gap.Start < gap.End {
			if err = ctx.Err(); err != nil {
				return result, err
			}
			if result.Pages == e.cfg.MaxPages {
				return finish(ErrPageBudget)
			}
			page, err := e.source.FetchPage(ctx, d, gap, e.cfg.PageSize)
			if err != nil {
				return result, err
			}
			if err = validatePage(page, key, gap, e.cfg.PageSize); err != nil {
				return result, err
			}
			if err = ctx.Err(); err != nil {
				return result, err
			}
			if _, err = e.repo.PutHistory(ctx, d, page.Bars, page.Coverage); err != nil {
				return result, err
			}
			result.Pages++
			gap.Start = page.Coverage.End
		}
	}
	return finish(nil)
}

func validatePage(p Page, key string, gap storage.Interval, limit int) error {
	actual, err := p.Dataset.Key()
	if err != nil || actual != key {
		return fmt.Errorf("%w: dataset mismatch", ErrInvalidPage)
	}
	c := p.Coverage
	if c.Start != gap.Start || c.End <= c.Start || c.End > gap.End || len(p.Bars) > limit {
		return fmt.Errorf("%w: range or size", ErrInvalidPage)
	}
	if _, err = storage.MissingRanges(c.Interval, []storage.CoverageRange{c}); err != nil {
		return fmt.Errorf("%w: coverage evidence", ErrInvalidPage)
	}
	for i, bar := range p.Bars {
		at := bar.Bar.OpenAt
		if bar.Validate() != nil || at < c.Start || at >= c.End || (i > 0 && p.Bars[i-1].Bar.OpenAt >= at) {
			return fmt.Errorf("%w: bar %d", ErrInvalidPage, i)
		}
	}
	return nil
}
