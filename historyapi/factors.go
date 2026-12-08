package historyapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type FactorReader interface {
	SelectRecord(context.Context,storage.Dataset,string,string,time.Time)(adjustment.Record,error)
}

// Owner config fixes raw identity and factor source; no registration or
// provider access on this route. Only the existing registry is consulted.
func factorHandler(c Config,reader FactorReader,source string)http.HandlerFunc{
	slots:=make(chan struct{},4)
	return func(w http.ResponseWriter,r *http.Request){
		q,e:=url.ParseQuery(r.URL.RawQuery)
		if e!=nil{fail(w,400,"invalid_request");return}
		for k,v:=range q{
			if (k!="symbol"&&k!="basis"&&k!="period"&&k!="session")||len(v)!=1||v[0]==""{fail(w,400,"invalid_request");return}
		}
		period:=q.Get("period")
		if period==""{period="1m"}
		if period!="1m"&&period!="1d"&&period!="1w"&&period!="1M"{fail(w,400,"invalid_request");return}
		session:=q.Get("session")
		if session==""{session="regular"}
		symbol,e:=hub.Normalize(q.Get("symbol"))
		if e!=nil||(session!="regular"&&!(session=="all"&&period=="1m"&&strings.HasSuffix(symbol,".US"))){fail(w,400,"invalid_request");return}
		d:=storage.Dataset{Symbol:symbol,Period:period,Session:session,Adjustment:"none",Source:c.Source,Scope:c.Scope,Basis:c.Basis}
		if _,e=d.Key();e!=nil||len(q.Get("basis"))>128{fail(w,400,"invalid_request");return}
		d.Symbol,_=hub.Normalize(d.Symbol)
		if reader==nil{fail(w,501,"factors_disabled");return}
		select{case slots<-struct{}{}:defer func(){<-slots}();default:fail(w,429,"factors_busy");return}
		ctx,cancel:=context.WithTimeout(r.Context(),3*time.Second)
		defer cancel()
		at:=time.Now()
		rec,e:=reader.SelectRecord(ctx,d,source,q.Get("basis"),at)
		if errors.Is(e,adjustment.ErrFactorUnavailable){fail(w,404,"factors_unavailable");return}
		if e!=nil||rec.Factors.Raw!=d||rec.Factors.Source!=source||(q.Has("basis")&&rec.Basis!=q.Get("basis")){fail(w,503,"factors_read_failed");return}
		if _,e=rec.Project(d,rec.Factors.Interval,nil,at);e!=nil{fail(w,503,"factors_read_failed");return}
		raw,e:=json.Marshal(rec)
		if e!=nil||len(raw)>1<<20||ctx.Err()!=nil{fail(w,503,"factors_read_failed");return}
		h:=sha256.Sum256(raw)
		w.Header().Set("Content-Type","application/json")
		w.Header().Set("Cache-Control","no-store")
		w.Header().Set("X-Factor-SHA256",hex.EncodeToString(h[:]))
		w.WriteHeader(200)
		_,_=w.Write(raw)
	}
}
