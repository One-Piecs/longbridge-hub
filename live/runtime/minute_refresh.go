package runtime

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var minuteRefreshKeys=[]string{"LB_HUB_MINUTE_REFRESH","LB_HUB_MINUTE_SYMBOLS","LB_HUB_MINUTE_CALENDAR_VERSION","LB_HUB_MINUTE_INTERVAL","LB_HUB_MINUTE_BATCHES","LB_HUB_MINUTE_REPAIR"}

func readMinuteRefresh(env func(string)string,pc persistenceConfig)(historysync.MinuteRunnerConfig,error){
	var c historysync.MinuteRunnerConfig
	switch env(minuteRefreshKeys[0]){
	case "","0":
		for _,k:=range minuteRefreshKeys[1:]{if env(k)!=""{return c,fmt.Errorf("minute refresh parameters require explicit opt-in")}}
		return c,nil
	case "1":
	default:return c,fmt.Errorf("invalid minute refresh opt-in")
	}
	if !pc.enabled{return c,fmt.Errorf("minute refresh requires persistent history")}
	symbols:=strings.Split(env(minuteRefreshKeys[1]),",")
	version:=env(minuteRefreshKeys[2])
	interval,e1:=time.ParseDuration(env(minuteRefreshKeys[3]))
	batches,e2:=strconv.Atoi(env(minuteRefreshKeys[4]))
	if len(symbols)>8||len(symbols)>pc.guard.MaxSymbols||version==""||e1!=nil||e2!=nil||interval<15*time.Second||interval>5*time.Minute||batches<1||batches>120{return c,fmt.Errorf("invalid explicit minute refresh limits")}
	seen:=map[string]bool{}
	for _,raw:=range symbols{
		s,e:=hub.Normalize(raw)
		if e!=nil||seen[s]{return c,fmt.Errorf("invalid or duplicate minute refresh symbol")}
		cal,e:=calendar.BundledDiagnostic(s,version)
		if e!=nil{return c,fmt.Errorf("minute refresh calendar version unavailable")}
		seen[s]=true
		c.Targets=append(c.Targets,historysync.MinuteRefreshTarget{Dataset:storage.Dataset{Symbol:s,Period:"1m",Session:"regular",Adjustment:"none",Source:pc.api.Source,Scope:pc.api.Scope,Basis:pc.api.Basis},Calendar:cal})
	}
	switch env("LB_HUB_MINUTE_REPAIR"){
	case "","0":
	case "1":c.RepairGaps=true
	default:return c,fmt.Errorf("invalid minute repair opt-in")
	}
	c.Interval,c.MaxBatches=interval,batches
	return c,nil
}

func withMinuteRefreshStatus(next http.Handler,token string,r *historysync.MinuteRunner)http.Handler{
	return http.HandlerFunc(func(w http.ResponseWriter,q *http.Request){
		if q.URL.Path!="/v3/minute-refresh-status"{next.ServeHTTP(w,q);return}
		w.Header().Set("Cache-Control","no-store")
		w.Header().Set("Content-Type","application/json")
		if token==""||subtle.ConstantTimeCompare([]byte(q.Header.Get("Authorization")),[]byte("Bearer "+token))!=1{w.WriteHeader(401);return}
		if q.Method!="GET"{w.Header().Set("Allow","GET");w.WriteHeader(405);return}
		if q.URL.RawQuery!=""{w.WriteHeader(400);return}
		if r==nil{_ = json.NewEncoder(w).Encode(map[string]any{"enabled":false,"coverage_certified":false});return}
		_ = json.NewEncoder(w).Encode(struct{
			Enabled bool `json:"enabled"`
			CoverageCertified bool `json:"coverage_certified"`
			historysync.MinuteRunnerStatus
		}{true,false,r.Status()})
	})
}
