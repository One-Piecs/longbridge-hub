package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// Export real owner-bound HTTP frames, with distinct producer identities.
// All times and trades are synthetic; no provider or production route.
func TestOpenBarOwnedEpochSSEContract(t *testing.T) {
	in,c,_:=minuteFixture(t)
	in.Dataset.Source="longbridge"
	at:=in.OpenAt
	var now atomic.Int64
	clock:=func()time.Time{return time.UnixMilli(now.Load())}
	var owner TradeEpochOwner
	defer owner.Close()
	cfg:=StreamConfig{RetainMinutes:3,MaxTrades:10}
	reader:=refFixture(func(context.Context,storage.Dataset,storage.Interval,int)(storage.CacheView,error){return storage.CacheView{},nil})
	var streams []string
	var previous *TradeEpoch
	for i:=0;i<2;i++{
		// Replacement starts from a fresh accumulator and its own boundary.
		base:=at+int64(i)*120000
		now.Store(base+1)
		epoch,e:=owner.Begin(in.Dataset,c,cfg,clock(),1)
		if e!=nil{t.Fatal(e)}
		_,handler,e:=owner.Handlers(epoch,"synthetic-contract-token",clock)
		if e!=nil{t.Fatal(e)}
		now.Store(base+60001)
		if e=owner.LoadSeed(context.Background(),epoch,reader,clock());e!=nil{t.Fatal(e)}
		p:=TradeBatch{Symbol:"AAPL.US",Sequence:1,ReceivedAt:base+60002,Trades:[]BatchTrade{{EventAt:base+60001,Price:"100",Size:int64(3+i),Session:"regular"}}}
		now.Store(base+60003)
		if previous!=nil{
			if e=owner.Apply(previous,p,clock());e!=ErrEpoch{t.Fatal("stale callback",e)}
		}
		if e=owner.Apply(epoch,p,clock());e!=nil{t.Fatal(e)}
		srv:=httptest.NewServer(handler)
		ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second)
		req,e:=http.NewRequestWithContext(ctx,"GET",srv.URL+"/v3/provisional-minute/events?symbol=AAPL.US",nil)
		if e!=nil{cancel();srv.Close();t.Fatal(e)}
		req.Header.Set("Authorization","Bearer synthetic-contract-token")
		resp,e:=srv.Client().Do(req)
		if e!=nil{cancel();srv.Close();t.Fatal(e)}
		func(){
			defer srv.Close();defer cancel();defer resp.Body.Close()
			if resp.StatusCode!=200{t.Fatal(resp.StatusCode)}
			sc:=bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte,1024),128<<10)
			var raw strings.Builder
			next:=func()ProvisionalEnvelope{
				t.Helper()
				var v ProvisionalEnvelope
				for j:=0;j<4;j++{
					if !sc.Scan(){t.Fatal("missing frame",sc.Err())}
					line:=sc.Text();raw.WriteString(line+"\n")
					if j==2&&json.Unmarshal([]byte(strings.TrimPrefix(line,"data: ")),&v)!=nil{t.Fatal(line)}
				}
				return v
			}
			id,_:=epoch.Identity()
			v:=next()
			if v.Status!="active"||v.StreamID!=id||len(v.Candles)!=1{t.Fatal(v)}
			if e=owner.Disconnect(epoch);e!=nil{t.Fatal(e)}
			v=next()
			if v.Status!="revoked"||v.StreamID!=id||len(v.Candles)!=0{t.Fatal(v)}
			if sc.Scan()||sc.Err()!=nil{t.Fatal("old stream did not end",sc.Err())}
			streams=append(streams,raw.String())
		}()
		previous=epoch
	}
	if path:=os.Getenv("HUB_SYNTHETIC_OWNED_EPOCH_OUT");path!=""{
		raw,e:=json.Marshal(streams);if e!=nil{t.Fatal(e)}
		if e=os.WriteFile(path,raw,0600);e!=nil{t.Fatal(e)}
	}
}
