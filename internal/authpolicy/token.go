// Package authpolicy contains credential validation shared by config and transport.
package authpolicy

import "crypto/subtle"

func ValidFactorAdminToken(admin, reader string) bool {
	if len(admin) < 32 || len(admin) > 256 || subtle.ConstantTimeCompare([]byte(admin), []byte(reader)) == 1 {
		return false
	}
	for _, c := range admin {
		if c < 33 || c > 126 {
			return false
		}
	}
	return true
}
