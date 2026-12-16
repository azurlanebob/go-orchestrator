package config

import (
	"os"
	"strings"
)

type Config struct {
	Port                     string
	AppEnv                   string
	ServiceName              string
	LinearAPIKey             string
	LinearWebhookSecret      string
	LinearReadyState         string
	LinearFallbackReadyState string
	LLMBaseURL               string
	LLMAPIKey                string
	LLMModel                 string
	SlackWebhookURL          string
	NewRelicLicenseKey       string
	OtelEndpoint             string
}

func Load() Config {
	return Config{
		Port:                     getEnv("PORT", "8081"),
		AppEnv:                   getEnv("APP_ENV", "production"),
		ServiceName:              getEnv("NEW_RELIC_APP_NAME", "azurlanebob-go-orchestrator"),
		LinearAPIKey:             strings.TrimSpace(os.Getenv("LINEAR_API_KEY")),
		LinearWebhookSecret:      strings.TrimSpace(os.Getenv("LINEAR_WEBHOOK_SECRET")),
		LinearReadyState:         getEnv("LINEAR_READY_STATE", "Ready for Dev"),
		LinearFallbackReadyState: getEnv("LINEAR_FALLBACK_READY_STATE", "Todo"),
		LLMBaseURL:               strings.TrimRight(strings.TrimSpace(os.Getenv("LLM_BASE_URL")), "/"),
		LLMAPIKey:                strings.TrimSpace(os.Getenv("LLM_API_KEY")),
		LLMModel:                 getEnv("LLM_MODEL", "qwen/qwen3.8-27b"),
		SlackWebhookURL:          strings.TrimSpace(os.Getenv("SLACK_WEBHOOK_URL")),
		NewRelicLicenseKey:       strings.TrimSpace(os.Getenv("NEW_RELIC_LICENSE_KEY")),
		OtelEndpoint:             strings.TrimRight(getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otlp.nr-data.net"), "/"),
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
