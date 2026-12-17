// Dedicated redacted live acceptance; no orders or artificial network faults.
package main

import (
 "context"
 "encoding/json"
 "errors"
 "flag"
 "fmt"
 "io"
 "math"
 "net"
 "net/http"
 "os"
 "strconv"
 "time"

 "github.com/gorilla/websocket"
)

const base = "127.0.0.1:44131"
const symbol = "SOXL.US"

type bar struct {
 Time int64
 Timestamp string
 Open, High, Low, Close float64
 Volume int64
 Session string
 Revision int64
 Quality string
}
type wrapped struct {
 Candlestick bar
 IsConfirmed *bool
 FinalKnown *bool
 Quality string
 Revision int64
}
type preview struct {
 Symbol, Period, Session string
 BarTime, EventTime int64
 Price float64
 HasTradeActivity *bool
}
type frame struct {
 Type, Protocol, SequenceScope, ConnectionID, StreamEpoch, Sequence, Watermark string
 HubCommit, Action, Symbol, Period, Session, RequestedSession, EffectiveSession, Reason string
 Features []string
 UpstreamEpoch, Epoch int64
 Candlesticks []wrapped
 Candlestick bar
 IsConfirmed *bool
 RepairedCandles []bar
 PendingTimes []int64
 PendingOverflow bool
 From, To int64
 Preview *preview
}
// Redacted validation context: no actual price, raw frame or credential.
type barFailure struct {
 Frame, Sequence, Session, Quality, Reason string
 Time, Revision int64
 Confirmed *bool
 ZeroOHLC, NonPositiveOHLC int
 VolumePositive bool
}
type stats struct {
 Failure *barFailure `json:",omitempty"`
 Session string
 EffectiveSession string
 HubCommit string
 Frames, Snapshots, SnapshotRows, Pushes, Confirmed, Previews, Reconcile, Repaired, Pending, Overflow, Gaps int
 EpochNotice, EpochGap bool
 CloseCode int
 Error string
}
type state struct {
 stats
 connection, epoch string
 sequence uint64
 ack bool
 upstreamEpoch, nextEpoch int64
}

func checkBar(b bar, session string) error {
 if b.Time<=0 || b.Volume<0 || b.Revision<0 {return errors.New("invalid bar identity or volume")}
 stamp,err:=time.Parse(time.RFC3339Nano,b.Timestamp)
 if err!=nil || stamp.Unix()!=b.Time {return errors.New("invalid timestamp")}
 for _,v:=range []float64{b.Open,b.High,b.Low,b.Close}{
  if v<=0||math.IsNaN(v)||math.IsInf(v,0){return errors.New("invalid price")}
 }
 if b.Low>min(b.Open,b.Close)||b.High<max(b.Open,b.Close){return errors.New("invalid OHLC")}
 switch b.Session {
 case "Intraday","Pre","Post","Overnight":
 default:return errors.New("unknown candle session")
 }
 if session=="intraday"&&b.Session!="Intraday"{return errors.New("RTH session leak")}
 return nil
}

func(s *state) checkFrameBar(f frame,b bar,confirmed *bool)error{
 err:=checkBar(b,s.Session)
 if err==nil{return nil}
 failure:=&barFailure{Frame:f.Type,Sequence:f.Sequence,Session:b.Session,Quality:b.Quality,Reason:err.Error(),Time:b.Time,Revision:b.Revision,Confirmed:confirmed,VolumePositive:b.Volume>0}
 for _,v:=range []float64{b.Open,b.High,b.Low,b.Close}{
  if v==0{failure.ZeroOHLC++}
  if v<=0{failure.NonPositiveOHLC++}
 }
 s.Failure=failure
 return err
}

func(s *state) accept(f frame) error {
 if f.Type=="pong"||f.Type=="ping"{return nil}
 n,err:=strconv.ParseUint(f.Sequence,10,64)
 if err!=nil||strconv.FormatUint(n,10)!=f.Sequence||n!=s.sequence+1||n==0{return errors.New("noncontiguous sequence")}
 if s.sequence==0{
  if f.Type!="capabilities"||f.Protocol!="reliable-v1"||f.SequenceScope!="connection"||f.ConnectionID==""||f.StreamEpoch==""{return errors.New("invalid capabilities")}
  features:=map[string]bool{};for _,x:=range f.Features{features[x]=true}
  for _,x:=range []string{"epoch","scoped_sequence","snapshot_watermark","candle_reconcile_hint","candle_price_preview"}{if !features[x]{return errors.New("required feature absent (enable unified US sessions)")}}
  s.connection,s.epoch,s.HubCommit=f.ConnectionID,f.StreamEpoch,f.HubCommit
  s.upstreamEpoch=f.UpstreamEpoch
 }else if f.ConnectionID!=s.connection||f.StreamEpoch!=s.epoch{return errors.New("envelope scope changed")}
 s.sequence=n;s.Frames++
 if s.EpochGap{return errors.New("business frame after epoch gap")}
 if s.EpochNotice&&!(f.Type=="gap"&&f.Reason=="transport_epoch_changed"){return errors.New("reconnect notice not followed by epoch gap")}
 switch f.Type {
 case "capabilities":
  if n!=1{return errors.New("duplicate capabilities")}
 case "ack":
  if s.ack||f.Action!="subscribe_candlesticks"||f.Symbol!=symbol||f.Period!="1m"||f.RequestedSession!=s.Session{return errors.New("invalid subscription ack identity")}
  // The opted-in unified US minute series has one all-session backing.
  if f.EffectiveSession!="all"||f.Session!=f.EffectiveSession{return errors.New("invalid unified backing session")}
  s.EffectiveSession=f.EffectiveSession;s.ack=true
 case "candlesticks_snapshot":
  if !s.ack||f.Symbol!=symbol||f.Period!="1m"{return errors.New("invalid snapshot identity")}
  if f.Session!=s.EffectiveSession{return errors.New("snapshot backing session mismatch")}
  if f.Watermark!=f.Sequence{return errors.New("snapshot watermark mismatch")}
  if len(f.Candlesticks)==0{return errors.New("empty snapshot")}
  last:=int64(0)
  for _,r:=range f.Candlesticks{
   if err:=s.checkFrameBar(f,r.Candlestick,r.IsConfirmed);err!=nil{return err}
   if r.Candlestick.Time<=last||r.IsConfirmed==nil||r.FinalKnown==nil||r.Revision!=r.Candlestick.Revision{return errors.New("invalid snapshot row ordering/finality")}
   if *r.IsConfirmed!=*r.FinalKnown||(*r.FinalKnown&&r.Quality!="CONFIRMED")||(!*r.FinalKnown&&r.Quality!="PROVISIONAL"){return errors.New("snapshot finality contradiction")}
   last=r.Candlestick.Time
  }
  s.Snapshots++;s.SnapshotRows+=len(f.Candlesticks)
 case "candlestick":
  if s.Snapshots==0||f.Symbol!=symbol||f.Period!="1m"||f.IsConfirmed==nil{return errors.New("push before snapshot or wrong series")}
  if err:=s.checkFrameBar(f,f.Candlestick,f.IsConfirmed);err!=nil{return err};s.Pushes++;if *f.IsConfirmed{s.Confirmed++}
 case "candle_price_preview":
  p:=f.Preview
  if p==nil{return errors.New("missing nested preview")}
  if !s.ack||f.Symbol!=symbol||f.Period!="1m"||p.Symbol!=f.Symbol||p.Period!=f.Period{return errors.New("preview identity mismatch")}
  if p.BarTime<=0||p.BarTime%60!=0||p.EventTime<p.BarTime||p.EventTime-p.BarTime>=60||p.Price<=0||math.IsNaN(p.Price)||math.IsInf(p.Price,0)||p.HasTradeActivity==nil{return errors.New("invalid nested preview values")}
  switch p.Session{case "Intraday","Pre","Post","Overnight":default:return errors.New("unknown preview session")}
  if s.Session=="intraday"&&p.Session!="Intraday"{return errors.New("RTH preview session leak")}
  s.Previews++
 case "candle_reconcile_needed":
  if !s.ack||f.Symbol!=symbol||f.Period!="1m"{return errors.New("invalid reconciliation identity")}
  if !f.PendingOverflow&&(f.From<=0||f.To<f.From){return errors.New("invalid reconciliation range")}
  for _,r:=range f.RepairedCandles{if err:=s.checkFrameBar(f,r,nil);err!=nil{return err};if r.Revision<=0{return errors.New("repair lacks revision")}}
  for _,v:=range f.PendingTimes{if v<=0{return errors.New("invalid pending identity")}}
  s.Reconcile++;s.Repaired+=len(f.RepairedCandles);s.Pending+=len(f.PendingTimes);if f.PendingOverflow{s.Overflow++}
 case "upstream_reconnected":
  if f.Epoch<=s.upstreamEpoch{return errors.New("reconnect epoch did not advance")};s.EpochNotice=true;s.nextEpoch=f.Epoch
 case "gap":
  s.Gaps++;if f.Reason=="transport_epoch_changed"{if !s.EpochNotice||f.Epoch!=s.nextEpoch{return errors.New("epoch gap without matching notice")};s.EpochGap=true}
 case "error":return errors.New("hub returned stream error")
 case "subscription_recovered","control":
 default:return errors.New("unexpected business frame")
 }
 return nil
}

type health struct {
 Status string
 Upstream struct{Ready bool; Status string; Epoch int64}
 Subscriptions struct{ConnectedClients, CandleAuditAttempts,CandleAuditFailures,CandleAuditMismatches,CandleAuditDirtySeries int64}
 Persistence struct{Ready,Unsafe bool; Errors,DirtyPending,DirtyOverflow,AuditWrites,AuditRows int64; AuditSkippedEpoch,AuditSkippedScope,AuditSkippedPage,AuditSkippedCut,AuditSkippedCommit *int64}
}
func readHealth() (health,error){
 var h health
 client:=http.Client{Timeout:5*time.Second,Transport:&http.Transport{},CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
 resp,err:=client.Get("http://"+base+"/health");if err!=nil{return h,errors.New("health unavailable")};defer resp.Body.Close()
 if resp.StatusCode!=200||json.NewDecoder(io.LimitReader(resp.Body,1<<20)).Decode(&h)!=nil{return h,errors.New("health response invalid")}
 if h.Status!="ok"||!h.Upstream.Ready||h.Upstream.Status!="connected"||!h.Persistence.Ready||h.Persistence.Unsafe||h.Persistence.DirtyPending!=0{return h,errors.New("hub not healthy/ready")}
 return h,nil
}
type outcome struct{ S stats; Epoch string; UpstreamEpoch, NextEpoch int64 }
func observe(ctx context.Context,token,session string,seconds time.Duration,ready chan<- bool) (out outcome){
 s:=state{stats:stats{Session:session}}
 signaled:=false
 defer func(){if !signaled&&ready!=nil{ready<-false};out=outcome{s.stats,s.epoch,s.upstreamEpoch,s.nextEpoch}}()
 bad:=func(msg string){s.Error=msg}
 dialer:=websocket.Dialer{HandshakeTimeout:8*time.Second}
 header:=http.Header{};if token!=""{header.Set("Authorization","Bearer "+token)}
 c,resp,err:=dialer.DialContext(ctx,"ws://"+base+"/v1/stream?protocol=reliable-v1",header)
 if err!=nil{if resp!=nil&&resp.Body!=nil{resp.Body.Close()};if resp!=nil{bad(fmt.Sprintf("stream handshake failed (HTTP %d)",resp.StatusCode))}else{bad("stream handshake failed")};return}
 defer c.Close();c.SetReadLimit(4<<20)
 if c.WriteJSON(map[string]string{"action":"subscribe_candlesticks","symbol":symbol,"period":"1m","session":session})!=nil{bad("subscription send failed");return}
 deadline:=time.Now().Add(seconds)
 _=c.SetReadDeadline(deadline)
 for {
  if s.Frames>=200000{bad("frame budget exhausted");return}
  kind,raw,err:=c.ReadMessage()
  if err!=nil{
   var closeErr *websocket.CloseError
   if errors.As(err,&closeErr){s.CloseCode=closeErr.Code;if s.EpochGap&&s.CloseCode==1011{return};bad("unexpected stream close");return}
   var ne net.Error
   if errors.As(err,&ne)&&ne.Timeout()&&time.Now().After(deadline.Add(-time.Second)){return}
   bad("stream read failed");return
  }
  var f frame
  if kind!=websocket.TextMessage||json.Unmarshal(raw,&f)!=nil{bad("invalid stream frame");return}
  if err=s.accept(f);err!=nil{bad(err.Error());return}
  if s.Snapshots>0&&!signaled&&ready!=nil{ready<-true;signaled=true}
 }
}

func verdict(a,b outcome,before,after health) map[string]any{
 result:=map[string]any{"all":a.S,"intraday":b.S,"audit_attempts":after.Subscriptions.CandleAuditAttempts-before.Subscriptions.CandleAuditAttempts,"audit_writes":after.Persistence.AuditWrites-before.Persistence.AuditWrites,"audit_rows":after.Persistence.AuditRows-before.Persistence.AuditRows}
 stream,audit,reconnect:="INCONCLUSIVE","INCONCLUSIVE","INCONCLUSIVE"
 if a.S.Error!=""||b.S.Error!=""{stream="FAIL"}else if a.S.Snapshots>0&&b.S.Snapshots>0&&a.S.Pushes>0&&a.Epoch==b.Epoch&&a.S.HubCommit==b.S.HubCommit&&!a.S.EpochGap&&!b.S.EpochGap{stream="PASS"}
 if after.Persistence.Errors!=before.Persistence.Errors||after.Persistence.DirtyOverflow!=before.Persistence.DirtyOverflow||after.Persistence.AuditWrites<before.Persistence.AuditWrites||after.Persistence.AuditRows<before.Persistence.AuditRows||after.Subscriptions.CandleAuditAttempts<before.Subscriptions.CandleAuditAttempts{audit="FAIL"}else if after.Upstream.Epoch==before.Upstream.Epoch&&after.Persistence.AuditWrites>before.Persistence.AuditWrites&&after.Persistence.AuditRows>before.Persistence.AuditRows&&after.Subscriptions.CandleAuditAttempts>before.Subscriptions.CandleAuditAttempts{audit="PASS"}
 // A notice/gap/1011 proves only the old socket boundary, not reseeding.
 if a.S.EpochGap&&b.S.EpochGap&&a.S.CloseCode==1011&&b.S.CloseCode==1011&&a.NextEpoch==b.NextEpoch{reconnect="BOUNDARY_OBSERVED"}
 result["stream_status"]=stream;result["audit_persistence_status"]=audit;result["epoch_boundary_status"]=reconnect
 result["audit_mismatches"]=after.Subscriptions.CandleAuditMismatches-before.Subscriptions.CandleAuditMismatches
 result["audit_failures"]=after.Subscriptions.CandleAuditFailures-before.Subscriptions.CandleAuditFailures
 result["audit_dirty_series"]=after.Subscriptions.CandleAuditDirtySeries
 skips:=map[string]any{}
 for _,v:=range []struct{name string; before,after *int64}{
  {"epoch",before.Persistence.AuditSkippedEpoch,after.Persistence.AuditSkippedEpoch},
  {"scope",before.Persistence.AuditSkippedScope,after.Persistence.AuditSkippedScope},
  {"page",before.Persistence.AuditSkippedPage,after.Persistence.AuditSkippedPage},
  {"cut",before.Persistence.AuditSkippedCut,after.Persistence.AuditSkippedCut},
  {"commit",before.Persistence.AuditSkippedCommit,after.Persistence.AuditSkippedCommit},
 }{
  if v.before!=nil&&v.after!=nil{skips[v.name]=*v.after-*v.before}else{skips[v.name]=nil}
 }
 result["audit_skipped"]=skips
 return result
}
func run() int{
 confirm:=flag.Bool("confirm-dedicated",false,"isolated test Hub only")
 seconds:=flag.Int("seconds",135,"observation duration 30..180 seconds")
 output:=flag.String("output","ws-v3.json","new redacted evidence file")
 flag.Parse()
 if !*confirm||*seconds<30||*seconds>180{fmt.Fprintln(os.Stderr,"dedicated test Hub and 30..180 seconds required");return 2}
 f,err:=os.OpenFile(*output,os.O_CREATE|os.O_EXCL|os.O_WRONLY,0600);if err!=nil{fmt.Fprintln(os.Stderr,"cannot create new evidence");return 2};defer f.Close()
 evidence:=map[string]any{"schema":1,"symbol":symbol,"period":"1m","port":44131,"utc":time.Now().UTC(),"seconds":*seconds}
 finish:=func(code int)int{enc:=json.NewEncoder(f);enc.SetIndent("","  ");if enc.Encode(evidence)!=nil{return 1};fmt.Printf("stream=%v audit=%v epoch_boundary=%v\n",evidence["stream_status"],evidence["audit_persistence_status"],evidence["epoch_boundary_status"]);return code}
 before,err:=readHealth()
 if err!=nil||before.Subscriptions.ConnectedClients!=0{evidence["error"]="dedicated ready Hub with zero clients required";return finish(1)}
 ctx,cancel:=context.WithTimeout(context.Background(),time.Duration(*seconds+30)*time.Second);defer cancel()
 ready:=make(chan bool,1);all:=make(chan outcome,1);rth:=make(chan outcome,1)
 token:=os.Getenv("LB_HUB_API_TOKEN")
 go func(){all<-observe(ctx,token,"all",time.Duration(*seconds)*time.Second,ready)}()
 if !<-ready{a:=<-all;evidence["all"]=a.S;evidence["error"]="ETH snapshot unavailable";return finish(1)}
 go func(){rth<-observe(ctx,token,"intraday",time.Duration(*seconds)*time.Second,nil)}()
 a,b:=<-all,<-rth
 after,err:=readHealth();if err!=nil{evidence["all"]=a.S;evidence["intraday"]=b.S;evidence["error"]="final health unavailable";return finish(1)}
 for k,v:=range verdict(a,b,before,after){evidence[k]=v}
 if evidence["epoch_boundary_status"]=="BOUNDARY_OBSERVED"{
  fresh:=observe(ctx,token,"all",15*time.Second,nil)
  evidence["post_epoch"]=fresh.S
  if fresh.S.Error==""&&fresh.S.Snapshots>0&&fresh.Epoch!=a.Epoch&&fresh.UpstreamEpoch==a.NextEpoch&&fresh.S.HubCommit==a.S.HubCommit{evidence["epoch_boundary_status"]="RESEED_OBSERVED"}
 }
 if evidence["stream_status"]=="FAIL"||evidence["audit_persistence_status"]=="FAIL"{return finish(1)}
 if evidence["stream_status"]=="PASS"&&evidence["audit_persistence_status"]=="PASS"{return finish(0)}
 return finish(2)
}
func main(){os.Exit(run())}
