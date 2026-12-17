package hub

import (
	"context"
	"time"
)

// Maintenance shares the existing persistence worker and performs one bounded
// batch per tick. It cannot contend for h.mu or the realtime path.
func(p *persistentCache) maintain(now time.Time){
	ctx,cancel:=context.WithTimeout(context.Background(),persistentIOTimeout)
	defer cancel()
	u,err:=p.store.Usage(ctx)
	if err!=nil{p.maintenanceErrors.Add(1);return}
	p.allocatedBytes.Store(u.AllocatedBytes)
	p.usedBytes.Store(u.UsedBytes)
	p.walBytes.Store(u.WALBytes)
	cutoff:=now.Add(-p.retention).Unix()
	if u.UsedBytes>p.softBytes{cutoff=0}
	n,err:=p.store.PruneOldest(ctx,cutoff,1024)
	if err!=nil{p.maintenanceErrors.Add(1);return}
	p.evictedRows.Add(int64(n))
	if err=p.store.Checkpoint(ctx);err!=nil{p.maintenanceErrors.Add(1)}
}
