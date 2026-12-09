package native

import (
 "context"
 "time"

 "github.com/One-Piecs/longbridge-hub/v3/hub"
 "github.com/One-Piecs/longbridge-hub/v3/historysync"
 "github.com/One-Piecs/longbridge-hub/v3/storage"
)

type HistoryQuery struct{
 Symbol,Period,Session string
 FromMS,ToMS int64
}
type CacheView = storage.CacheView
type HistoryResult = historysync.Result
type HistoryBudget = storage.BudgetView

// Native preview exposes raw history only. Scope/source/basis are owned by
// Config, not caller-supplied; no bypass of retention or factor policy.
// HistoryDataset identifies the raw series. Owner scope/source/basis cannot
// be supplied by callers, including cursor and factor readers.
type HistoryDataset struct{Symbol,Period,Session string}
func(e *Engine) series(q HistoryDataset)(storage.Dataset,error){
 d:=storage.Dataset{Symbol:q.Symbol,Period:q.Period,Session:q.Session,Adjustment:"none",Source:e.opts.Source,Scope:e.opts.Scope,Basis:e.opts.Basis}
 if _,err:=d.Key();err!=nil{return d,err}
 d.Symbol,_=hub.Normalize(d.Symbol)
 return d,nil
}
func(e *Engine) dataset(q HistoryQuery)(storage.Dataset,storage.Interval,error){
 return e.datasetWithSpan(q,31*24*time.Hour)
}
func(e *Engine) datasetWithSpan(q HistoryQuery,span time.Duration)(storage.Dataset,storage.Interval,error){
 d,err:=e.series(HistoryDataset{q.Symbol,q.Period,q.Session})
 if err!=nil{return d,storage.Interval{},err}
 if q.FromMS<0||q.ToMS<=q.FromMS||q.ToMS-q.FromMS>span.Milliseconds(){return d,storage.Interval{},ErrInvalid}
 return d,storage.Interval{Start:q.FromMS,End:q.ToMS},nil
}
func(e *Engine) HistoryView(ctx context.Context,q HistoryQuery,limit int)(CacheView,error){
 s,finish,err:=e.borrow(ctx,false);if err!=nil{return CacheView{},err};defer finish()
 if s.HistoryService==nil{return CacheView{},ErrUnsupported}
 if limit<1||limit>1000{return CacheView{},ErrInvalid}
 d,i,err:=e.dataset(q);if err!=nil{return CacheView{},err}
 return s.HistoryService.View(ctx,d,i,limit)
}
func(e *Engine) SyncHistory(ctx context.Context,q HistoryQuery,maxAge time.Duration)(HistoryResult,error){
 s,finish,err:=e.borrow(ctx,false);if err!=nil{return HistoryResult{},err};defer finish()
 if s.HistoryService==nil{return HistoryResult{},ErrUnsupported}
 if maxAge<0||maxAge>24*time.Hour{return HistoryResult{},ErrInvalid}
 d,i,err:=e.dataset(q);if err!=nil{return HistoryResult{},err}
 return s.HistoryService.FillWithMaxAge(ctx,d,i,maxAge)
}
func(e *Engine) HistoryBudget(ctx context.Context)(HistoryBudget,error){
 s,finish,err:=e.borrow(ctx,false);if err!=nil{return HistoryBudget{},err};defer finish()
 if s.HistoryService==nil{return HistoryBudget{},ErrUnsupported}
 return s.HistoryService.Budget(ctx)
}
