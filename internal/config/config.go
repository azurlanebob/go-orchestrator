package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type LLMProviderEndpoint struct {
	Name    string
	BaseURL string
	APIKey  string
	Model   string
}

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
	LLMEndpoints             []LLMProviderEndpoint
	LLMFallbackCooldown      time.Duration
	SlackWebhookURL          string
	NewRelicLicenseKey       string
	OtelEndpoint             string
	RedisSentinelHosts       []string
	RedisMasterName          string
	RedisPassword            string
	DevQueueKey              string
	PMReviewMode             string
}

func Load() Config {
	cooldownSec := 300
	if v := strings.TrimSpace(os.Getenv("LLM_FALLBACK_COOLDOWN_SEC")); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed >= 10 && parsed <= 3600 {
			cooldownSec = parsed
		}
	}

	primaryBase := strings.TrimRight(strings.TrimSpace(os.Getenv("LLM_BASE_URL")), "/")
	primaryKey := strings.TrimSpace(os.Getenv("LLM_API_KEY"))
	primaryModel := getEnv("LLM_MODEL", "qwen/qwen3.8-27b")

	var endpoints []LLMProviderEndpoint
	hasName := make(map[string]bool)
	appendEndpoint := func(ep LLMProviderEndpoint) {
		if IsDeprecatedLLMProvider(ep.Name, ep.BaseURL) {
			return
		}
		endpoints = append(endpoints, ep)
		if name := strings.ToLower(strings.TrimSpace(ep.Name)); name != "" {
			hasName[name] = true
		}
	}

	if primaryBase != "" && primaryKey != "" {
		appendEndpoint(LLMProviderEndpoint{
			Name:    getEnv("LLM_PROVIDER_NAME", inferProviderName(primaryBase, "primary")),
			BaseURL: primaryBase,
			APIKey:  primaryKey,
			Model:   primaryModel,
		})
	}
	for i := 1; i <= 5; i++ {
		prefix := fmt.Sprintf("LLM_FALLBACK_%d_", i)
		fbBase := strings.TrimRight(strings.TrimSpace(os.Getenv(prefix+"BASE_URL")), "/")
		fbKey := strings.TrimSpace(os.Getenv(prefix + "API_KEY"))
		if fbBase == "" || fbKey == "" {
			continue
		}
		fbModel := strings.TrimSpace(os.Getenv(prefix + "MODEL"))
		if fbModel == "" {
			fbModel = primaryModel
		}
		appendEndpoint(LLMProviderEndpoint{
			Name:    getEnv(prefix+"NAME", inferProviderName(fbBase, fmt.Sprintf("fallback-%d", i))),
			BaseURL: fbBase,
			APIKey:  fbKey,
			Model:   fbModel,
		})
	}

	if groqKey := strings.TrimSpace(os.Getenv("GROQ_API_KEY")); groqKey != "" && !hasName["groq"] {
		appendEndpoint(LLMProviderEndpoint{
			Name:    "groq",
			BaseURL: strings.TrimRight(getEnv("GROQ_BASE_URL", "https://api.groq.com/openai/v1"), "/"),
			APIKey:  groqKey,
			Model:   getEnv("GROQ_MODEL", "qwen/qwen3.8-27b"),
		})
	}
	if orKey := strings.TrimSpace(os.Getenv("OPENROUTER_API_KEY")); orKey != "" && !hasName["openrouter"] {
		appendEndpoint(LLMProviderEndpoint{
			Name:    "openrouter",
			BaseURL: strings.TrimRight(getEnv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1"), "/"),
			APIKey:  orKey,
			Model:   getEnv("OPENROUTER_MODEL", "google/gemma-4-31b-it:free"),
		})
	}

	var sentinels []string
	for _, raw := range strings.Split(os.Getenv("REDIS_SENTINEL_HOSTS"), ",") {
		host := strings.TrimSpace(raw)
		host = strings.TrimPrefix(host, "tcp://")
		if host != "" {
			sentinels = append(sentinels, host)
		}
	}

	return Config{
		Port:                     getEnv("PORT", "8081"),
		AppEnv:                   getEnv("APP_ENV", "production"),
		ServiceName:              getEnv("NEW_RELIC_APP_NAME", "azurlanebob-go-orchestrator"),
		LinearAPIKey:             strings.TrimSpace(os.Getenv("LINEAR_API_KEY")),
		LinearWebhookSecret:      strings.TrimSpace(os.Getenv("LINEAR_WEBHOOK_SECRET")),
		LinearReadyState:         getEnv("LINEAR_READY_STATE", "Ready for Dev"),
		LinearFallbackReadyState: getEnv("LINEAR_FALLBACK_READY_STATE", "Todo"),
		LLMBaseURL:               primaryBase,
		LLMAPIKey:                primaryKey,
		LLMModel:                 primaryModel,
		LLMEndpoints:             endpoints,
		LLMFallbackCooldown:      time.Duration(cooldownSec) * time.Second,
		SlackWebhookURL:          strings.TrimSpace(os.Getenv("SLACK_WEBHOOK_URL")),
		NewRelicLicenseKey:       strings.TrimSpace(os.Getenv("NEW_RELIC_LICENSE_KEY")),
		OtelEndpoint:             strings.TrimRight(getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otlp.nr-data.net"), "/"),
		RedisSentinelHosts:       sentinels,
		RedisMasterName:          getEnv("REDIS_MASTER_NAME", "mymaster"),
		RedisPassword:            os.Getenv("REDIS_PASSWORD"),
		DevQueueKey:              getEnv("DEV_QUEUE_KEY", "azurlane:dev:queue"),
		PMReviewMode:             strings.ToLower(getEnv("PM_REVIEW_MODE", "queue")),
	}
}

// IsDeprecatedLLMProvider reports whether a provider name or URL refers to a retired paid provider (e.g. gptproto).
func IsDeprecatedLLMProvider(name, baseURL string) bool {
	return strings.Contains(strings.ToLower(name), "gptproto") ||
		strings.Contains(strings.ToLower(baseURL), "gptproto")
}

func inferProviderName(rawURL, fallback string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return fallback
	}
	host := strings.ToLower(u.Hostname())
	switch {
	case strings.Contains(host, "groq"):
		return "groq"
	case strings.Contains(host, "openrouter"):
		return "openrouter"
	case strings.Contains(host, "cerebras"):
		return "cerebras"
	case strings.Contains(host, "github"):
		return "github-models"
	case strings.Contains(host, "ollama") || u.Port() == "11434":
		return "ollama"
	default:
		return host
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
