package hub

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func entitlementFixture(now time.Time)[]UpstreamPackageInfo{
	return []UpstreamPackageInfo{
		{Key:"US_TEST",Name:"US display",Description:"first locale",StartAt:now.Add(-time.Hour).Format(time.RFC3339Nano),EndAt:now.Add(time.Hour).Format(time.RFC3339Nano)},
		{Key:"OTHER_TEST",Name:"other display",EndAt:now.Add(24*time.Hour).Format(time.RFC3339Nano)},
	}
}
func TestPersistentEntitlementKeysetCanonical(t *testing.T){
	now:=time.Date(2026,12,17,3,0,0,0,time.UTC)
	p:=entitlementFixture(now)
	keys,ok:=persistentEntitlementKeys(p,now)
	if !ok||!reflect.DeepEqual(keys,[]string{"OTHER_TEST","US_TEST"}){t.Fatalf("keys=%v ok=%v",keys,ok)}
	for _,tc:=range []struct{name string;change func([]UpstreamPackageInfo)[]UpstreamPackageInfo;valid bool;same bool}{
		{"reorder",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{return []UpstreamPackageInfo{p[1],p[0]}},true,true},
		{"display and renewal",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].Name="translated";p[0].Description="changed";p[0].StartAt=now.Add(-time.Minute).Format(time.RFC3339);p[0].EndAt=now.Add(2*time.Hour).Format(time.RFC3339);return p},true,true},
		{"valid duplicate",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{return append(p,p[0])},true,true},
		{"removed package",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{return p[:1]},true,false},
		{"different package",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].Key="DELAYED_TEST";return p},true,false},
		{"expired",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].EndAt=now.Format(time.RFC3339);return p},false,false},
		{"future",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].StartAt=now.Add(time.Minute).Format(time.RFC3339);return p},false,false},
		{"malformed expiry",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].EndAt="bad";return p},false,false},
		{"malformed start",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].StartAt="bad";return p},false,false},
		{"empty key",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{p[0].Key=" ";return p},false,false},
		{"expired duplicate",func(p []UpstreamPackageInfo)[]UpstreamPackageInfo{q:=p[0];q.EndAt=now.Format(time.RFC3339);return append(p,q)},false,false},
	}{
		t.Run(tc.name,func(t *testing.T){
			got,ok:=persistentEntitlementKeys(tc.change(entitlementFixture(now)),now)
			if ok!=tc.valid||(ok&&reflect.DeepEqual(got,keys)!=tc.same){t.Fatalf("got=%v ok=%v",got,ok)}
		})
	}
	a,ok:=persistentEntitlementKeys(nil,now)
	b,ok2:=persistentEntitlementKeys([]UpstreamPackageInfo{},now)
	if !ok||!ok2||a==nil||b==nil||!reflect.DeepEqual(a,b){t.Fatal("nil/empty not canonical")}
}

func TestPersistentRestartEightSeriesEntitlementMetadataDrift(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	p.meta.Packages=entitlementFixture(now)
	ctx:=context.Background()
	open:=func()*MarketGateway{return NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})}
	g:=open()
	var opts []HistoryKlineOptions
	var want [][]NormalizedCandlestick
	for _,symbol:=range []string{"SOXL.US","SOXS.US"}{
		for _,period:=range []PeriodKey{Period1m,Period5m}{
			for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
				q:=historyFixtureOpts(p,0,19,false);q.Symbol=symbol;q.Period=period;q.Session=session
				rows,_,err:=g.GetHistoryCandlesticks(ctx,q)
				if err!=nil||len(rows)!=20{g.Close();t.Fatalf("cold %s/%s/%s %v",symbol,period,session,err)}
				opts=append(opts,q);want=append(want,rows)
			}
		}
	}
	if p.history!=8||g.persistent.pageWrites.Load()!=4{g.Close();t.Fatalf("cold calls=%d",p.history)}
	g.Close()
	// Model the actual incident: the same account and entitlement products
	// reconnect with different localized metadata and renewed validity windows.
	p.meta.Packages[0].Name="new locale"
	p.meta.Packages[0].Description="new metadata"
	p.meta.Packages[0].StartAt=now.Add(-time.Minute).Format(time.RFC3339)
	p.meta.Packages[0].EndAt=now.Add(48*time.Hour).Format(time.RFC3339)
	p.meta.Packages[0],p.meta.Packages[1]=p.meta.Packages[1],p.meta.Packages[0]
	p.meta.Epoch++
	g=open()
	defer g.Close()
	for i,q:=range opts{
		rows,_,err:=g.GetHistoryCandlesticks(ctx,q)
		if err!=nil||!reflect.DeepEqual(rows,want[i]){t.Fatalf("warm %d %v",i,err)}
	}
	if p.history!=8||g.persistent.hits.Load()!=8||g.persistent.pageHits.Load()!=4{t.Fatalf("warm calls=%d health=%+v",p.history,g.persistent.health())}
	q:=opts[0]
	original,_,ok:=g.persistentKey(ctx,q.Symbol,q.Period,q.Adjust,q.Session)
	if !ok{t.Fatal("scope unavailable")}
	for _,tc:=range []struct{name string;change func()}{
		{"member",func(){p.meta.MemberID=new(int64(8))}},
		{"level",func(){p.meta.QuoteLevel="other"}},
		{"region",func(){g.config.Region="other"}},
		{"package",func(){p.meta.Packages[0].Key="OTHER_CHANGED"}},
	}{
		t.Run(tc.name,func(t *testing.T){
			meta:=cloneMeta(p.meta);region:=g.config.Region
			defer func(){p.meta=meta;g.config.Region=region}()
			tc.change()
			k,_,ok:=g.persistentKey(ctx,q.Symbol,q.Period,q.Adjust,q.Session)
			if !ok||k==original{t.Fatal("permission scope collision")}
			calls:=p.history
			if _,_,err:=g.GetHistoryCandlesticks(ctx,q);err!=nil||p.history!=calls+1{t.Fatalf("cross-scope replay %v",err)}
		})
	}
	p.meta.Packages[0].EndAt=now.Format(time.RFC3339)
	if _,_,ok:=g.persistentKey(ctx,q.Symbol,q.Period,q.Adjust,q.Session);ok{t.Fatal("expired package authorized")}
}

func TestPersistentLegacyNamespaceNotAdopted(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.meta.Packages=entitlementFixture(now)
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	q:=historyFixtureOpts(p,0,9,false)
	raw,err:=json.Marshal([]any{"longbridge-ws/raw-us-1m/v1",cfg.Region,*p.meta.MemberID,p.meta.QuoteLevel,p.meta.Packages})
	if err!=nil{t.Fatal(err)}
	old:=persistence.Series{Namespace:fmt.Sprintf("%x",sha256.Sum256(raw)),Symbol:q.Symbol,Period:string(q.Period),Adjust:string(q.Adjust),Session:string(q.Session)}
	token,err:=g.persistent.store.BeginObservation(ctx,old)
	if err!=nil{t.Fatal(err)}
	proof:=&persistence.Proof{Range:persistence.Range{From:p.rows[0].Time,To:p.rows[9].Time},Evidence:fmt.Sprintf("dense-v1:%d",now.Unix())}
	if err=g.persistent.store.Commit(ctx,old,token,toDisk(p.rows[:10]),proof);err!=nil{t.Fatal(err)}
	if _,_,err=g.GetHistoryCandlesticks(ctx,q);err!=nil||p.history!=1{t.Fatalf("legacy namespace adopted %v",err)}
}
