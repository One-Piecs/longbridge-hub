package runtime

import (
	"bufio"
	"context"
	"os/signal"
	"syscall"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

var managedKeys = append([]string{
	"LB_CLIENT_ID", "LB_HUB_TOKEN", "LB_HUB_DATA", "LB_HUB_PERSIST",
	"LB_HUB_SOCKS5_PROXY", "LB_HUB_UPSTREAM_PROXY",
	"LB_HUB_LAN_LISTEN", "LB_HUB_LAN_CIDR", "LB_HUB_LAN_TOKEN", "LB_HUB_LAN_CERT", "LB_HUB_LAN_KEY",
	"LB_HUB_PERSIST_ALLOWED", "LB_HUB_DATA_SCOPE", "LB_HUB_HISTORY_REQUESTS",
	"LB_HUB_HISTORY_SYMBOLS", "LB_HUB_HISTORY_WINDOW",
	"LB_HUB_FACTOR_SOURCE", "LB_HUB_FACTOR_IMPORT_ALLOWED", "LB_HUB_FACTOR_ADMIN_TOKEN",
	"LB_HUB_QUOTE_SYMBOLS", "LB_HUB_QUOTE_REQUESTS", "LB_HUB_QUOTE_CONCURRENT",
	"LB_HUB_EVENT_STARTS", "LB_HUB_EVENT_CONCURRENT", "LB_HUB_QUOTE_WINDOW", "LB_HUB_EVENT_LIFETIME",
},minuteRefreshKeys...)

// The managed file is deliberately not a shell or general dotenv file.
func readManagedValues(r io.Reader) (map[string]string, error) {
	allowed := make(map[string]bool)
	for _, k := range managedKeys {
		allowed[k] = true
	}
	values := make(map[string]string)
	s := bufio.NewScanner(io.LimitReader(r, 16385))
	s.Buffer(make([]byte, 1024), 4096)
	total := 0
	for s.Scan() {
		line := s.Text()
		total += len(line) + 1
		if total > 16384 {
			return nil, fmt.Errorf("managed config too large")
		}
		if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok || !allowed[k] {
			return nil, fmt.Errorf("unknown or malformed managed config key")
		}
		if _, ok := values[k]; ok {
			return nil, fmt.Errorf("duplicate managed config key")
		}
		if strings.ContainsAny(v, "\x00\r\n") || strings.TrimSpace(v) != v {
			return nil, fmt.Errorf("invalid managed config value")
		}
		values[k] = v
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("cannot parse managed config")
	}
	return values,nil
}
func validateManagedValues(values map[string]string)(map[string]string,error){
	if !filepath.IsAbs(values["LB_HUB_DATA"]) {
		return nil, fmt.Errorf("managed data path must be absolute")
	}
	if len(values["LB_HUB_TOKEN"]) < 16 {
		return nil, fmt.Errorf("require managed token of at least 16 characters")
	}
	if id:=values["LB_CLIENT_ID"];id!=""&&!validOAuthClientID(id){return nil,fmt.Errorf("invalid managed client ID")}
	if _,err:=readUpstreamProxy(func(k string)string{return values[k]});err!=nil{return nil,err}
	if _,err:=readLAN(func(k string)string{return values[k]});err!=nil{return nil,err}
	if _, err := readQuotePolicy(func(k string) string { return values[k] }); err != nil {
		return nil, err
	}
	pc, err := readPersistenceConfig(func(k string) string { return values[k] }, values["LB_HUB_TOKEN"])
	if err != nil {return nil,err}
	if _,err=readMinuteRefresh(func(k string)string{return values[k]},pc);err!=nil{return nil,err}
	return values, nil
}

func readManagedConfig(r io.Reader)(map[string]string,error){
	values,err:=readManagedValues(r);if err!=nil{return nil,err};return validateManagedValues(values)
}
func loadManagedValues(path string) (map[string]string, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("managed config path must be absolute")
	}
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() > 16384 {
		return nil, fmt.Errorf("require regular bounded managed config file")
	}
	if runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("managed config permissions are not private")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("cannot open managed config")
	}
	defer f.Close()
	return readManagedValues(f)
}
func loadManagedConfig(path string)(map[string]string,error){
	values,err:=loadManagedValues(path);if err!=nil{return nil,err}
	// Linux's original installed file leaves the data path to the unit.
	// Resolve it only for the exact standard installation, never for an
	// arbitrary env-file or from inherited environment.
	if runtime.GOOS=="linux"{
		home,e:=os.UserHomeDir()
		if e==nil&&filepath.IsAbs(home)&&filepath.Clean(path)==filepath.Join(home,".config","longbridge-hub-v3","hub.env"){
			want:=filepath.Join(home,".longbridge-hub-v3")
			if v:=values["LB_HUB_DATA"];v!=""&&v!=want{return nil,fmt.Errorf("installed V3 data path override refused")}
			values["LB_HUB_DATA"]=want
		}
	}
	return validateManagedValues(values)
}

func runManaged(path string, diagnostic bool, out io.Writer) error {
	values, err := loadManagedConfig(path)
	if err != nil {
		return err
	}
	if diagnostic {
		return doctor(func(k string) string { return values[k] }, out)
	}
	ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM);defer stop()
	return runRuntime(ctx,func(k string)string{return values[k]},cliQuoteFactory,nil)
}

func applyManagedValues(values map[string]string)error{
	var err error
	// Managed keys absent from the file cannot be inherited accidentally.
	for _, k := range managedKeys {
		if v, ok := values[k]; ok {
			err = os.Setenv(k, v)
		} else {
			err = os.Unsetenv(k)
		}
		if err != nil {
			return fmt.Errorf("cannot apply managed configuration")
		}
	}
	return nil
}
