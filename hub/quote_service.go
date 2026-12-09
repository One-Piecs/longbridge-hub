package hub

import (
 "context"
 "time"
)

// QuoteService is the transport-neutral admission boundary for quotes,
// permission probes and subscriptions. One instance per Engine session;
// all adapters must share it. The low-level Hub is not a client API.
type QuoteService struct{
 hub *Hub
 gate *quoteGate
}
func NewQuoteService(h *Hub,p QuotePolicy)(*QuoteService,error){
 if h==nil||!p.valid(){return nil,ErrInvalid}
 return &QuoteService{hub:h,gate:newQuoteGate(p,time.Now)},nil
}
func(s *QuoteService) Budget()map[string]any{return s.gate.view()}

func normalizeQuoteSymbols(ss []string,max int)([]string,error){
 if len(ss)<1||len(ss)>max{return nil,ErrInvalid}
 out:=make([]string,0,len(ss));seen:=map[string]bool{}
 for _,symbol:=range ss{
  n,e:=Normalize(symbol);if e!=nil||seen[n]{return nil,ErrInvalid}
  seen[n]=true;out=append(out,n)
 }
 return out,nil
}
func(s *QuoteService) Pull(ctx context.Context,symbols []string)([]Quote,error){
 ss,e:=normalizeQuoteSymbols(symbols,s.gate.policy.MaxSymbols);if e!=nil{return nil,e}
 if e=ctx.Err();e!=nil{return nil,e}
 if !s.gate.take(false){return nil,ErrCapacity}
 defer s.gate.release(false)
 call,cancel:=context.WithTimeout(ctx,5*time.Second);defer cancel()
 return s.hub.Quotes(call,ss)
}

// Stream owns admission and subscription cleanup until consume returns.
// The callback must honor its context and must not retain the event channel.
// The same bounded lifetime and per-symbol churn accounting apply to all
// consumers. The caller must join calls before closing the underlying Hub.
func(s *QuoteService) Stream(ctx context.Context,symbols []string,consume func(context.Context,<-chan Event)error)error{
 ss,e:=normalizeQuoteSymbols(symbols,min(s.gate.policy.MaxSymbols,MaxStreamSymbols));if e!=nil||consume==nil{return ErrInvalid}
 if e=ctx.Err();e!=nil{return e}
 if !s.gate.takeUnits(true,len(ss)){return ErrCapacity}
 defer s.gate.release(true)
 call,cancel:=context.WithTimeout(ctx,s.gate.policy.StreamLifetime);defer cancel()
 ch,stop,e:=s.hub.SubscribeMany(call,ss);if e!=nil{return e}
 defer stop()
 return consume(call,ch)
}
