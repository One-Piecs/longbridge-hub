package hub

import(
 "context"
 "errors"
 "net/http/httptest"
 "testing"
 "time"
)

func TestQuoteServiceSharedHTTPAndDirectBudget(t *testing.T){
 p:=DefaultQuotePolicy();p.PullsPerWindow=2
 provider:=&quoteCountProvider{}
 h:=New(provider,4,4);defer h.Close()
 svc,e:=NewQuoteService(h,p);if e!=nil{t.Fatal(e)}
 handler:=HandlerWithQuoteService(svc,"fixture-token")
 call:=func(path string)int{
  req:=httptest.NewRequest("GET",path,nil);req.Header.Set("Authorization","Bearer fixture-token")
  w:=httptest.NewRecorder();handler.ServeHTTP(w,req);return w.Code
 }
 ctx:=context.Background()
 if _,e=svc.Pull(ctx,[]string{"AAPL.US","US:AAPL"});!errors.Is(e,ErrInvalid){t.Fatal(e)}
 if _,e=svc.Pull(ctx,[]string{"AAPL.US"});e!=nil{t.Fatal(e)}
 if call("/v3/quote?symbols=MSFT.US")!=200{t.Fatal("HTTP pull failed")}
 if _,e=svc.Pull(ctx,[]string{"700.HK"});!errors.Is(e,ErrCapacity){t.Fatal(e)}
 if call("/v3/quote?symbols=700.HK")!=429||provider.pulls!=2||svc.Budget()["pulls_used"]!=2{t.Fatal("budgets diverged")}
}

func TestQuoteServiceStreamCleanup(t *testing.T){
 p:=DefaultQuotePolicy();p.StreamStartsPerWindow=2;p.StreamLifetime=time.Second
 provider:=&fake{};h:=New(provider,4,4);defer h.Close()
 svc,e:=NewQuoteService(h,p);if e!=nil{t.Fatal(e)}
 ctx:=context.Background()
 e=svc.Stream(ctx,[]string{"AAPL.US","MSFT.US"},func(c context.Context,ch <-chan Event)error{
  if _,ok:=c.Deadline();!ok{t.Error("missing stream deadline")}
  h.Publish(Quote{Symbol:"AAPL.US",Last:"10",EventAt:time.Now().UnixMilli()})
  select{case ev:=<-ch:if ev.Quote.Symbol!="AAPL.US"{t.Error(ev)};case <-c.Done():t.Error("missing push")}
  return nil
 })
 if e!=nil{t.Fatal(e)}
 if svc.Budget()["active_streams"]!=0||svc.Budget()["stream_starts_used"]!=2||h.Status()["clients"]!=0||provider.unsub!=2{t.Fatal("stream not drained",svc.Budget())}
 if e=svc.Stream(ctx,[]string{"AAPL.US"},func(context.Context,<-chan Event)error{t.Error("exhausted budget admitted");return nil});!errors.Is(e,ErrCapacity){t.Fatal(e)}
}
