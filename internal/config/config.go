// Package config holds process defaults. Secrets come from the environment or mounted files.
package config

import "os"

// Notice is the synthetic-data marker. This lab is not a Bloom Energy system.
const Notice = "SIMULATED_EDGE_NOT_A_BLOOM_SITE"

const (
	DefaultTCPAddr      = "127.0.0.1:9701"
	DefaultUDPAddr      = "127.0.0.1:9702"
	DefaultHTTPAddr     = "127.0.0.1:9700"
	DefaultCloudListen  = "127.0.0.1:9800"
	DefaultCloudURL     = "http://127.0.0.1:9800"
	DefaultQueue        = 10000
	DefaultMaxPending   = 100000
	DefaultMaxConns     = 128
	DefaultReadTimeout  = 5
	DefaultWriteTimeout = 5
)

// Env returns the environment value or fallback when the variable is empty.
func Env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
