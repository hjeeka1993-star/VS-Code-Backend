// Package config loads runtime settings from environment variables.
package config

import "github.com/kelseyhightower/envconfig"

// Config holds every setting the app needs. Each field is filled from an
// environment variable (twelve-factor style). If the variable is unset, the
// `default` tag value is used so the app "just works" in local development.
type Config struct {
	Port         string   `envconfig:"PORT" default:"8000"`
	DatabaseURL  string   `envconfig:"DATABASE_URL" default:"postgres://orders:orders@localhost:5432/orders?sslmode=disable"`
	KafkaBrokers []string `envconfig:"KAFKA_BROKERS" default:"localhost:9092"`
	CORSOrigins  []string `envconfig:"CORS_ORIGINS" default:"http://localhost:5173"`

	// Case management (added in 0002). Defaults: 24h SLA, scanned every 60s.
	// For demos you can set CASE_SLA_SECONDS=10 and SLA_SCAN_INTERVAL_SECONDS=5.
	SLASeconds          int `envconfig:"CASE_SLA_SECONDS" default:"86400"`
	SLAScanIntervalSecs int `envconfig:"SLA_SCAN_INTERVAL_SECONDS" default:"60"`
}

// Load reads the environment into a Config.
func Load() (Config, error) {
	var c Config
	if err := envconfig.Process("", &c); err != nil {
		return Config{}, err
	}
	return c, nil
}
