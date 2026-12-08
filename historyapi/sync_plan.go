package historyapi

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type coverageReader interface {
	Coverage(context.Context, storage.Dataset, storage.Interval) ([]storage.CoverageRange,error)
}

type SyncPlan struct {
	Dataset storage.Dataset `json:"dataset"`
	Interval storage.Interval `json:"interval"`
	AsOf int64 `json:"as_of"`
	MaxAgeSeconds int64 `json:"max_age_seconds"`
	Unverified []storage.Interval `json:"unverified_ranges"`
	RefreshPending []storage.Interval `json:"refresh_pending_ranges"`
	Complete bool `json:"coverage_complete"`
}

// A local evidence sample, never a reservation or a calendar gap claim.
// The sync engine independently replans at admission; this read cannot fill.
func syncPlanHandler(reader Reader,c Config,now func()time.Time)http.HandlerFunc{
	return func(w http.ResponseWriter,r *http.Request){
		q,e:=url.ParseQuery(r.URL.RawQuery)
		if e!=nil||len(q)!=7{fail(w,400,"invalid_request");return}
		for _,k:=range []string{"symbol","period","session","adjustment","from","to","max_age_seconds"}{
			if len(q[k])!=1||q.Get(k)==""{fail(w,400,"invalid_request");return}
		}
		from,e1:=strconv.ParseInt(q.Get("from"),10,64)
		to,e2:=strconv.ParseInt(q.Get("to"),10,64)
		age,e3:=strconv.ParseInt(q.Get("max_age_seconds"),10,64)
		d,i,e:= (request{Symbol:q.Get("symbol"),Period:q.Get("period"),Session:q.Get("session"),Adjustment:q.Get("adjustment"),From:from,To:to}).dataset(c)
		at:=now()
		if e!=nil||e1!=nil||e2!=nil||e3!=nil||age<0||age>86400||to>at.UnixMilli()||d.Session!="regular"||d.Adjustment!="none"||(d.Period!="1m"&&d.Period!="1d"){
			fail(w,400,"invalid_request");return
		}
		cr,ok:=reader.(coverageReader)
		if !ok{fail(w,501,"coverage_plan_disabled");return}
		ctx,cancel:=context.WithTimeout(r.Context(),5*time.Second);defer cancel()
		ranges,e:=cr.Coverage(ctx,d,i)
		if e!=nil||len(ranges)>10000{fail(w,503,"coverage_plan_unavailable");return}
		missing,e:=storage.MissingRanges(i,ranges)
		if e!=nil{fail(w,503,"coverage_plan_unavailable");return}
		pending,e:=storage.RefreshRanges(i,ranges,at,time.Duration(age)*time.Second)
		if e!=nil||ctx.Err()!=nil{fail(w,503,"coverage_plan_unavailable");return}
		send(w,200,SyncPlan{d,i,at.UnixMilli(),age,missing,pending,len(missing)==0})
	}
}
