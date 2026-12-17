package hub

import (
	"context"
	"testing"
	"time"
)

func TestPersistentMaintenanceEviction(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	cfg.PersistenceRetentionDays=1
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil{t.Fatal("scope unavailable")}
	g.finishPersistentAudit(ctx,o,p.rows[:10])
	g.persistent.maintain(now.Add(48*time.Hour))
	if g.persistent.evictedRows.Load()!=10{t.Fatalf("evicted %d, errors %d",g.persistent.evictedRows.Load(),g.persistent.maintenanceErrors.Load())}
	_,ok,err:=g.persistent.store.LatestRange(ctx,o.key)
	if err!=nil || ok{t.Fatalf("evicted proof remains: %v %v",ok,err)}
}
