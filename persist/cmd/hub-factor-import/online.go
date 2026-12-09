package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
)

func submitFactor(endpoint, token string, raw []byte, pin string, expected adjustment.View) ([]byte, error) {
	u, e := url.Parse(endpoint)
	if e != nil || u.Scheme != "http" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" || !historyapi.ValidFactorAdminToken(token, "") {
		return nil, fmt.Errorf("require HTTP loopback endpoint and factor admin token")
	}
	ip := net.ParseIP(u.Hostname())
	port, e := strconv.Atoi(u.Port())
	if ip == nil || !ip.IsLoopback() || e != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("require HTTP loopback IP and explicit port")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+u.Host+"/v3/admin/factors/import", bytes.NewReader(raw))
	if e != nil {
		return nil, e
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Factor-Import-Permit", "1")
	req.Header.Set("X-Factor-Input-SHA256", pin)
	transport := &http.Transport{DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, MaxResponseHeaderBytes: 64 << 10}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, e := client.Do(req)
	if e != nil {
		return nil, fmt.Errorf("online factor import outcome unknown; verify registry before explicit identical resubmission")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("online factor import HTTP %d; no automatic retry", resp.StatusCode)
	}
	body, e := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	pins := resp.Header.Values("X-Factor-SHA256")
	sum := sha256.Sum256(body)
	if e != nil || len(body) > 1<<20 || len(pins) != 1 || pins[0] != hex.EncodeToString(sum[:]) {
		return nil, fmt.Errorf("unverified factor receipt")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var rec adjustment.Record
	if dec.Decode(&rec) != nil || dec.Decode(new(any)) != io.EOF || rec.Basis != expected.Dataset.Basis || !reflect.DeepEqual(rec.Factors, expected.Factors) {
		return nil, fmt.Errorf("factor receipt identity mismatch")
	}
	if _, e = rec.Project(expected.Factors.Raw, expected.Interval, nil, time.Now()); e != nil {
		return nil, fmt.Errorf("invalid registered factor receipt")
	}
	return body, nil
}
