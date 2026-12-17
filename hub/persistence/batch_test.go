package persistence

import (
	"context"
	"testing"
)

func TestVerifiedBatchRevisionAcrossChunks(t *testing.T){
	s,k,_,_:=fixture(t)
	bars:=make([]Bar,150)
	for i:=range bars{bars[i]=row(int64(i+1)*60)}
	r:=Range{60,9000}
	commit(t,s,k,bars,&Proof{r,"verified"})
	for _,i:=range []int{0,63,64,127,149}{bars[i].Close=12}
	commit(t,s,k,bars,&Proof{r,"revised"})
	commit(t,s,k,bars,&Proof{r,"unchanged"})
	got:=read(t,s,k,r)
	if !got.Covered || len(got.Bars)!=150{t.Fatalf("batch coverage %+v",got)}
	for i,b:=range got.Bars{
		want:=int64(0)
		if bars[i].Close==12{want=1}
		if b.Close!=bars[i].Close || b.Revision!=want{t.Fatalf("row %d: %+v expected revision %d",i,b,want)}
	}
	// Invalid omission in the final chunk must roll back all earlier chunks.
	bars[0].Close=10
	err:=s.Commit(context.Background(),k,token(t,s,k),bars[:149],&Proof{r,"omits-last"})
	if err!=ErrCoverage{t.Fatalf("omission: %v",err)}
	got=read(t,s,k,r)
	if !got.Covered || len(got.Bars)!=150 || got.Bars[0].Close!=12 || got.Bars[0].Revision!=1{t.Fatal("chunk rollback failed")}
}
