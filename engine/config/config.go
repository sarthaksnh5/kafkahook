package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

// ConsumerMode controls how Kafka partition consumers are started.
type ConsumerMode string

const (
	ConsumerModeStandalone ConsumerMode = "standalone"
	ConsumerModeGroup      ConsumerMode = "group"
)

// Config holds all application configuration loaded from environment variables.
type Config struct {
	KafkaBrokers        string
	KafkaGroupID        string
	KafkaConsumerMode   ConsumerMode
	KafkaAutoImport     bool
	PostgresDSN         string
	RedisAddr           string
	APIPort             int
	LogLevel            string
	CORSAllowedOrigins  []string
	DeliveryWorkerMax   int
}

// Load reads configuration from environment variables, optionally loading a .env file first.
// Returns an error if any required variable is missing.
func Load() (*Config, error) {
	_ = godotenv.Load()

	cfg := &Config{
		KafkaBrokers:  os.Getenv("KAFKA_BROKERS"),
		KafkaGroupID:  os.Getenv("KAFKA_GROUP_ID"),
		PostgresDSN:   os.Getenv("POSTGRES_DSN"),
		RedisAddr:     os.Getenv("REDIS_ADDR"),
		LogLevel:      envOrDefault("LOG_LEVEL", "info"),
		KafkaConsumerMode: ConsumerMode(envOrDefault("KAFKA_CONSUMER_MODE", string(ConsumerModeStandalone))),
	}

	if cfg.KafkaBrokers == "" {
		return nil, fmt.Errorf("config.Load: KAFKA_BROKERS is required")
	}
	if cfg.KafkaGroupID == "" {
		return nil, fmt.Errorf("config.Load: KAFKA_GROUP_ID is required")
	}
	if cfg.PostgresDSN == "" {
		return nil, fmt.Errorf("config.Load: POSTGRES_DSN is required")
	}
	if cfg.RedisAddr == "" {
		return nil, fmt.Errorf("config.Load: REDIS_ADDR is required")
	}
	if cfg.KafkaConsumerMode != ConsumerModeStandalone && cfg.KafkaConsumerMode != ConsumerModeGroup {
		return nil, fmt.Errorf("config.Load: KAFKA_CONSUMER_MODE must be standalone or group")
	}

	portStr := envOrDefault("API_PORT", "8080")
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("config.Load: invalid API_PORT %q: %w", portStr, err)
	}
	cfg.APIPort = port

	cfg.CORSAllowedOrigins = parseCSV(envOrDefault(
		"CORS_ALLOWED_ORIGINS",
		"http://localhost:5173,http://localhost:3000",
	))

	cfg.DeliveryWorkerMax = envIntOrDefault("DELIVERY_WORKER_MAX", 32)
	cfg.KafkaAutoImport = envBoolOrDefault("KAFKA_AUTO_IMPORT_TOPICS", true)

	return cfg, nil
}

func parseCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func envOrDefault(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func envIntOrDefault(key string, defaultVal int) int {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return defaultVal
	}
	return n
}

func envBoolOrDefault(key string, defaultVal bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return defaultVal
	}
	return b
}
