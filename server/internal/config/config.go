package config

import (
	"encoding/json"
	"errors"
	"github.com/taunote/tau-sync-server/internal/auth"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Archives                                       map[string]Archive
	Address, DataDir                               string
	Tokens                                         map[string][]string
	Retention, AuthTimeout, Heartbeat, IdleTimeout time.Duration
	MaxObjectBytes                                 int64
	RateLimit, MaxConnections                      int
}

func Load() (Config, error) { return Parse(os.Getenv) }
func Parse(get func(string) string) (Config, error) {
	value := Config{Address: ":8080", DataDir: ".tau-sync-data", Tokens: map[string][]string{}, Retention: 168 * time.Hour, AuthTimeout: 5 * time.Second, Heartbeat: 15 * time.Second, IdleTimeout: 45 * time.Second, MaxObjectBytes: 128 * 1024 * 1024, RateLimit: 500, MaxConnections: 1024}
	if text := get("TAU_SYNC_ADDR"); text != "" {
		value.Address = text
	}
	if text := get("TAU_SYNC_DATA_DIR"); text != "" {
		value.DataDir = text
	}
	if text := get("TAU_SYNC_TOKENS"); text != "" {
		if json.Unmarshal([]byte(text), &value.Tokens) != nil {
			return Config{}, errors.New("invalid_token_configuration")
		}
	}
	if token := get("TAU_SYNC_TOKEN"); token != "" {
		namespace := get("TAU_SYNC_NAMESPACE")
		if namespace == "" {
			namespace = "default"
		}
		value.Tokens[token] = []string{namespace}
	}
	if err := value.parseArchives(get("TAU_SYNC_ARCHIVES")); err != nil {
		return Config{}, err
	}
	if len(value.Tokens) == 0 {
		return Config{}, errors.New("access_token_required")
	}
	for token, names := range value.Tokens {
		if len(token) < 32 || strings.ContainsAny(token, "\r\n") || len(names) == 0 {
			return Config{}, errors.New("access_tokens_require_at_least_32_characters")
		}
		for _, namespace := range names {
			if !auth.ValidNamespace(namespace) {
				return Config{}, errors.New("invalid_namespace")
			}
		}
	}
	durations := map[string]*time.Duration{"TAU_SYNC_RETENTION": &value.Retention, "TAU_SYNC_AUTH_TIMEOUT": &value.AuthTimeout, "TAU_SYNC_HEARTBEAT": &value.Heartbeat, "TAU_SYNC_IDLE_TIMEOUT": &value.IdleTimeout}
	for name, target := range durations {
		if text := get(name); text != "" {
			parsed, err := time.ParseDuration(text)
			if err != nil || parsed <= 0 {
				return Config{}, errors.New("invalid_duration_configuration")
			}
			*target = parsed
		}
	}
	if value.IdleTimeout <= value.Heartbeat {
		return Config{}, errors.New("idle_timeout_must_exceed_heartbeat")
	}
	if text := get("TAU_SYNC_MAX_OBJECT_BYTES"); text != "" {
		number, err := strconv.ParseInt(text, 10, 64)
		if err != nil || number < 1 || number > 1024*1024*1024 {
			return Config{}, errors.New("invalid_object_budget")
		}
		value.MaxObjectBytes = number
	}
	for name, target := range map[string]*int{"TAU_SYNC_RATE_LIMIT": &value.RateLimit, "TAU_SYNC_MAX_CONNECTIONS": &value.MaxConnections} {
		if text := get(name); text != "" {
			number, err := strconv.Atoi(text)
			if err != nil || number < 1 || number > 100_000 {
				return Config{}, errors.New("invalid_capacity")
			}
			*target = number
		}
	}
	return value, nil
}
