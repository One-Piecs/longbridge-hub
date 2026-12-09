package native

import (
 "context"
 "strings"
 "time"

 "github.com/One-Piecs/longbridge-hub/v3/adjustment"
)

type FactorRecord = adjustment.Record

// Factors reads one registered snapshot for the owner-configured source.
// Empty basis chooses the latest record known locally by asOf; zero asOf
// uses the current time. This does not establish corporate-action authority
// or coverage of a caller's desired bar interval. No writes or provider I/O.
func(e *Engine) Factors(ctx context.Context,q HistoryDataset,basis string,asOf time.Time)(FactorRecord,error){
 s,finish,err:=e.borrow(ctx,false);if err!=nil{return FactorRecord{},err};defer finish()
 if s.Factors==nil{return FactorRecord{},ErrUnsupported}
 d,err:=e.series(q);if err!=nil{return FactorRecord{},err}
 if len(basis)>128||(d.Period!="1m"&&d.Period!="1d"&&d.Period!="1w"&&d.Period!="1M")||(d.Session!="regular"&&!(d.Session=="all"&&d.Period=="1m"&&strings.HasSuffix(d.Symbol,".US"))){return FactorRecord{},ErrInvalid}
 if asOf.IsZero(){asOf=time.Now()}
 select{case e.factorSlots<-struct{}{}:defer func(){<-e.factorSlots}();default:return FactorRecord{},ErrCapacity}
 call,cancel:=context.WithTimeout(ctx,3*time.Second);defer cancel()
 rec,err:=s.Factors.SelectRecord(call,d,e.opts.HistoryOptions.FactorSource,basis,asOf)
 if err!=nil{return FactorRecord{},err}
 if rec.Factors.Raw!=d||rec.Factors.Source!=e.opts.HistoryOptions.FactorSource||(basis!=""&&rec.Basis!=basis){return FactorRecord{},ErrInvalid}
 if _,err=rec.Project(d,rec.Factors.Interval,nil,asOf);err!=nil{return FactorRecord{},err}
 if err=call.Err();err!=nil{return FactorRecord{},err}
 return rec,nil
}
