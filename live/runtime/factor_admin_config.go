package runtime

import hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"

func readFactorAdminConfig(env func(string) string, token string) (string, error) {
	return hubconfig.ReadFactorAdminConfig(env, token)
}
