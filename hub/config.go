package hub

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// HubConfig holds runtime configuration loaded from environment variables.
type HubConfig struct {
	PersistenceEnabled bool
	PersistencePath string
	PersistenceRetentionDays int // calendar days; zero uses default
	PersistenceSoftMB int
	PersistenceHardMB int
	Hosts              []string
	Port               int
	APIToken           string
	RatePerSec         float64
	RateBurst          int
	MaxConcurrent      int
	MaxQueue           int
	HistoryConcurrency int // history wire work in flight at once (DESIGN §6 default 1)
	// HistoryCursorContract declares which cursor semantics the hub asserts:
	// "unverified" (default) or "probed-2026-12-05" after the authorized probe.
	HistoryCursorContract string
	MaxSubscriptions      int
	UnsubGraceMs          int
	QuoteTTLMs            int
	StaticTTLMs           int
	AuthMode              string // auto | oauth | apikey
	OAuthConfigPath       string
	OAuthClientID         string
	OAuthCallbackPort     int
	AppKey                string
	AppSecret             string
	AccessToken           string
	PushCandlestickMode   string // realtime | confirmed
	// OvernightMode decides what the 23/5 global session does: "quarantine"
	// (default) counts and skips its ticks, "synthesize" builds overnight bars.
	OvernightMode string
	// UnifiedUSSessions keeps one all-session backing series for US intraday
	// charts; RTH is a filtered view of that series.
	UnifiedUSSessions bool
	Language      string // zh-CN | zh-HK | en
	Region        string // "" | global | cn
	UpstreamProxy string // optional socks5/http/https proxy URL
}

// ResolveOAuthTokenPath returns the standard Longbridge OpenAPI OAuth token path.
func ResolveOAuthTokenPath(clientID, homeDir string) string {
	if homeDir == "" {
		var err error
		homeDir, err = os.UserHomeDir()
		if err != nil {
			homeDir = os.Getenv("HOME")
		}
	}
	return filepath.Join(homeDir, ".longbridge", "openapi", "tokens", clientID)
}

type savedOAuthConfig struct {
	ClientID string `json:"clientId"`
	SavedAt  string `json:"savedAt"`
}

// ReadSavedOAuthClientID reads clientId from oauth.json if present and valid.
func ReadSavedOAuthClientID(oauthConfigPath string) string {
	data, err := os.ReadFile(oauthConfigPath)
	if err != nil {
		return ""
	}
	var parsed savedOAuthConfig
	if err := json.Unmarshal(data, &parsed); err != nil {
		return ""
	}
	return strings.TrimSpace(parsed.ClientID)
}

// SaveOAuthClientID writes oauth.json with owner-only permissions.
func SaveOAuthClientID(oauthConfigPath, clientID string) error {
	dir := filepath.Dir(oauthConfigPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	payload := savedOAuthConfig{
		ClientID: clientID,
		SavedAt:  time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(oauthConfigPath, raw, 0o600)
}

// DefaultConfig returns standard defaults for embedding longbridge-hub in-process.
func DefaultConfig(oauthConfigPath string) HubConfig {
	oauthClientID := ""
	if oauthConfigPath != "" {
		oauthClientID = ReadSavedOAuthClientID(oauthConfigPath)
	}
	return HubConfig{
		Hosts:                 []string{"127.0.0.1"},
		Port:                  0,
		RatePerSec:            6,
		RateBurst:             6,
		MaxConcurrent:         3,
		MaxQueue:              200,
		HistoryConcurrency:    1,
		HistoryCursorContract: HistoryContractDeclaredUnverified,
		MaxSubscriptions:      480,
		UnsubGraceMs:          60_000,
		QuoteTTLMs:            2_500,
		StaticTTLMs:           86_400_000,
		AuthMode:              "oauth",
		OAuthConfigPath:       oauthConfigPath,
		OAuthClientID:         oauthClientID,
		OAuthCallbackPort:     60355,
		PushCandlestickMode:   "realtime",
		OvernightMode:         OvernightModeQuarantine,
		Language:              "zh-CN",
	}
}

// LoadEnvFile reads KEY=VALUE pairs from a dotenv/hub.env file into process env
// without overwriting variables already set in the environment.
func LoadEnvFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "export "); ok {
			line = strings.TrimSpace(rest)
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		val = strings.TrimSpace(val)
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
	return scanner.Err()
}

// LoadConfig loads and validates configuration from lookupEnv (defaults to os.Getenv).
func LoadConfig(lookupEnv func(string) string) (HubConfig, error) {
	if lookupEnv == nil {
		lookupEnv = os.Getenv
	}
	homeDir, err := os.UserHomeDir()
	if err != nil || homeDir == "" {
		homeDir = lookupEnv("HOME")
	}

	defaultOAuthPath := filepath.Join(homeDir, ".config", "longbridge-hub", "oauth.json")
	oauthConfigPath := strings.TrimSpace(lookupEnv("LB_HUB_OAUTH_CONFIG_PATH"))
	if oauthConfigPath == "" {
		oauthConfigPath = defaultOAuthPath
	}

	oauthClientID := strings.TrimSpace(lookupEnv("LONGBRIDGE_OAUTH_CLIENT_ID"))
	if oauthClientID == "" {
		oauthClientID = ReadSavedOAuthClientID(oauthConfigPath)
	}

	authModeRaw := strings.ToLower(strings.TrimSpace(lookupEnv("LB_HUB_AUTH_MODE")))
	if authModeRaw == "" {
		authModeRaw = "auto"
	}
	if authModeRaw != "auto" && authModeRaw != "oauth" && authModeRaw != "apikey" {
		return HubConfig{}, fmt.Errorf("invalid LB_HUB_AUTH_MODE=%q (use auto, oauth, or apikey)", authModeRaw)
	}

	overnightMode, err := NormalizeOvernightMode(lookupEnv("LB_HUB_OVERNIGHT_MODE"))
	if err != nil {
		return HubConfig{}, err
	}

	unifiedUSSessions := false
	switch strings.ToLower(strings.TrimSpace(lookupEnv("LB_HUB_UNIFIED_US_SESSIONS"))) {
	case "", "0", "false":
	case "1", "true":
		unifiedUSSessions = true
	default:
		return HubConfig{}, fmt.Errorf("invalid LB_HUB_UNIFIED_US_SESSIONS (use true or false)")
	}

	pushModeRaw := strings.ToLower(strings.TrimSpace(lookupEnv("LONGBRIDGE_PUSH_CANDLESTICK_MODE")))
	pushCandlestickMode := "realtime"
	if pushModeRaw == "confirmed" {
		pushCandlestickMode = "confirmed"
	}

	langRaw := strings.TrimSpace(lookupEnv("LONGBRIDGE_LANGUAGE"))
	language := "zh-CN"
	switch langRaw {
	case "en":
		language = "en"
	case "zh-HK":
		language = "zh-HK"
	}

	port, err := readEnvInt(lookupEnv, "LB_HUB_PORT", 44130, 1024, 65535)
	if err != nil {
		return HubConfig{}, err
	}
	ratePerSec, err := readEnvFloat(lookupEnv, "LB_HUB_RATE_PER_SEC", 6, 0.5, 50)
	if err != nil {
		return HubConfig{}, err
	}
	rateBurst, err := readEnvInt(lookupEnv, "LB_HUB_RATE_BURST", 6, 1, 50)
	if err != nil {
		return HubConfig{}, err
	}
	maxConcurrent, err := readEnvInt(lookupEnv, "LB_HUB_MAX_CONCURRENT", 3, 1, 10)
	if err != nil {
		return HubConfig{}, err
	}
	maxQueue, err := readEnvInt(lookupEnv, "LB_HUB_MAX_QUEUE", 200, 1, 5000)
	if err != nil {
		return HubConfig{}, err
	}
	historyConcurrency, err := readEnvInt(lookupEnv, "LB_HUB_HISTORY_CONCURRENCY", 1, 1, 10)
	if err != nil {
		return HubConfig{}, err
	}
	historyCursorContract, err := NormalizeHistoryContractDeclaration(lookupEnv("LB_HUB_HISTORY_CURSOR_CONTRACT"))
	if err != nil {
		return HubConfig{}, err
	}
	maxSubscriptions, err := readEnvInt(lookupEnv, "LB_HUB_MAX_SUBSCRIPTIONS", 480, 1, 500)
	if err != nil {
		return HubConfig{}, err
	}
	unsubGraceMs, err := readEnvInt(lookupEnv, "LB_HUB_UNSUB_GRACE_MS", 60_000, 0, 3_600_000)
	if err != nil {
		return HubConfig{}, err
	}
	quoteTTLMs, err := readEnvInt(lookupEnv, "LB_HUB_QUOTE_TTL_MS", 2_500, 100, 60_000)
	if err != nil {
		return HubConfig{}, err
	}
	staticTTLMs, err := readEnvInt(lookupEnv, "LB_HUB_STATIC_TTL_MS", 86_400_000, 1_000, 604_800_000)
	if err != nil {
		return HubConfig{}, err
	}
	oauthCallbackPort, err := readEnvInt(lookupEnv, "LONGBRIDGE_OAUTH_CALLBACK_PORT", 60355, 1024, 65535)
	if err != nil {
		return HubConfig{}, err
	}
	regionRaw := strings.ToLower(strings.TrimSpace(cmp.Or(
		lookupEnv("LB_HUB_REGION"),
		lookupEnv("LONGBRIDGE_REGION"),
		lookupEnv("LONGPORT_REGION"),
	)))
	if regionRaw != "" && regionRaw != "global" && regionRaw != "cn" {
		return HubConfig{}, fmt.Errorf("invalid LB_HUB_REGION=%q (use global or cn)", regionRaw)
	}

	upstreamProxy, err := NormalizeUpstreamProxy(cmp.Or(
		strings.TrimSpace(lookupEnv("LB_HUB_SOCKS5_PROXY")),
		strings.TrimSpace(lookupEnv("LB_HUB_UPSTREAM_PROXY")),
	))
	if err != nil {
		return HubConfig{}, err
	}

	persistEnabled := false
	switch strings.ToLower(strings.TrimSpace(lookupEnv("LB_HUB_PERSISTENCE_ENABLED"))) {
	case "", "0", "false":
	case "1", "true": persistEnabled = true
	default: return HubConfig{}, fmt.Errorf("invalid LB_HUB_PERSISTENCE_ENABLED")
	}
	persistDays,err:=readEnvInt(lookupEnv,"LB_HUB_CACHE_RETENTION_DAYS",180,1,3650)
	if err!=nil{return HubConfig{},err}
	persistSoft,err:=readEnvInt(lookupEnv,"LB_HUB_CACHE_SOFT_LIMIT_MB",5120,1,1048576)
	if err!=nil{return HubConfig{},err}
	persistHard,err:=readEnvInt(lookupEnv,"LB_HUB_CACHE_HARD_LIMIT_MB",10240,1,1048576)
	if err!=nil{return HubConfig{},err}
	if persistSoft>=persistHard{return HubConfig{},fmt.Errorf("cache soft limit must be less than hard limit")}
	persistPath := strings.TrimSpace(lookupEnv("LB_HUB_PERSISTENCE_PATH"))
	if persistPath == "" { persistPath = filepath.Join(filepath.Dir(oauthConfigPath), "data", "market.db") }
	return HubConfig{
		PersistenceEnabled: persistEnabled,
		PersistencePath: persistPath,
		PersistenceRetentionDays:persistDays,
		PersistenceSoftMB:persistSoft,
		PersistenceHardMB:persistHard,
		Hosts:                 parseHosts(lookupEnv("LB_HUB_HOSTS")),
		Port:                  port,
		APIToken:              strings.TrimSpace(lookupEnv("LB_HUB_API_TOKEN")),
		RatePerSec:            ratePerSec,
		RateBurst:             rateBurst,
		MaxConcurrent:         maxConcurrent,
		MaxQueue:              maxQueue,
		HistoryConcurrency:    historyConcurrency,
		HistoryCursorContract: historyCursorContract,
		MaxSubscriptions:      maxSubscriptions,
		UnsubGraceMs:          unsubGraceMs,
		QuoteTTLMs:            quoteTTLMs,
		StaticTTLMs:           staticTTLMs,
		AuthMode:              authModeRaw,
		OAuthConfigPath:       oauthConfigPath,
		OAuthClientID:         oauthClientID,
		OAuthCallbackPort:     oauthCallbackPort,
		AppKey:                strings.TrimSpace(lookupEnv("LONGBRIDGE_APP_KEY")),
		AppSecret:             strings.TrimSpace(lookupEnv("LONGBRIDGE_APP_SECRET")),
		AccessToken:           strings.TrimSpace(lookupEnv("LONGBRIDGE_ACCESS_TOKEN")),
		PushCandlestickMode:   pushCandlestickMode,
		OvernightMode:         overnightMode,
		UnifiedUSSessions:     unifiedUSSessions,
		Language:              language,
		Region:                regionRaw,
		UpstreamProxy:         upstreamProxy,
	}, nil
}

func parseHosts(raw string) []string {
	var hosts []string
	for part := range strings.SplitSeq(raw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" && !slices.Contains(hosts, trimmed) {
			hosts = append(hosts, trimmed)
		}
	}
	if len(hosts) == 0 {
		return []string{"127.0.0.1"}
	}
	return hosts
}

func readEnvInt(lookup func(string) string, name string, fallback, minVal, maxVal int) (int, error) {
	raw := strings.TrimSpace(lookup(name))
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < minVal || parsed > maxVal {
		return 0, fmt.Errorf("invalid environment variable %s=%q (expected %d..%d)", name, raw, minVal, maxVal)
	}
	return parsed, nil
}

func readEnvFloat(lookup func(string) string, name string, fallback, minVal, maxVal float64) (float64, error) {
	raw := strings.TrimSpace(lookup(name))
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < minVal || parsed > maxVal {
		return 0, fmt.Errorf("invalid environment variable %s=%q (expected %v..%v)", name, raw, minVal, maxVal)
	}
	return parsed, nil
}
