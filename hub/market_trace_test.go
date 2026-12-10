package hub

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMarketTraceSelectedMarketOnly(t *testing.T){
	path:=filepath.Join(t.TempDir(),"trace.jsonl")
	t.Setenv("LB_HUB_TRACE_FILE",path)
	t.Setenv("LB_HUB_TRACE_SYMBOL","SOXL.US")
	t.Setenv("LB_HUB_TRACE_PERIOD","1m")
	stop,err:=StartMarketTrace();if err!=nil{t.Fatal(err)}
	defer stop()
	traceMarketWire("written",[]byte(`{"type":"quote","symbol":"SOXL.US","connectionId":"opaque-connection","sequence":"7","data":{"symbol":"SOXL.US","lastDone":34.5,"time":1800000000},"token":"DO_NOT_RECORD"}`),"")
	traceMarketWire("written",[]byte(`{"type":"quote","symbol":"OTHER.US","data":{"lastDone":10}}`),"")
	traceMarketWire("written",[]byte(`{"type":"error","symbol":"SOXL.US","message":"DO_NOT_RECORD"}`),"")
	traceMarket(marketTraceRow{Kind:"preview_decision",Symbol:"SOXL.US",Period:"5m",Reason:"wrong_period"})
	stop()
	data,err:=os.ReadFile(path);if err!=nil{t.Fatal(err)}
	if strings.Contains(string(data),"DO_NOT_RECORD")||strings.Contains(string(data),"opaque-connection")||strings.Contains(string(data),"OTHER.US")||strings.Contains(string(data),"wrong_period"){t.Fatal("trace leaked excluded content")}
	lines:=strings.Split(strings.TrimSpace(string(data)),"\n")
	if len(lines)!=2{t.Fatalf("expected quote and footer: %s",data)}
	var row marketTraceRow
	if err:=json.Unmarshal([]byte(lines[0]),&row);err!=nil||row.Kind!="written_quote"||row.Sequence!="7"||row.Quote==nil{t.Fatalf("bad quote: %+v %v",row,err)}
	if err:=json.Unmarshal([]byte(lines[1]),&row);err!=nil||row.Kind!="end"||row.Dropped!=0{t.Fatal("invalid footer")}
}
