package config

import (
	"strings"
	"testing"
)

func TestConfigurationRequiresStrongCredentialsWithoutEchoingThem(t *testing.T) {
	secret := "private-canary"
	_, err := Parse(func(key string) string {
		if key == "TAU_SYNC_TOKENS" {
			return secret
		}
		return ""
	})
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("invalid credentials leaked")
	}
	value, err := Parse(func(key string) string {
		if key == "TAU_SYNC_TOKEN" {
			return strings.Repeat("a", 32)
		}
		return ""
	})
	if err != nil || value.Tokens[strings.Repeat("a", 32)][0] != "default" {
		t.Fatal("single-token configuration failed")
	}
	_, err = Parse(func(key string) string {
		if key == "TAU_SYNC_TOKEN" {
			return strings.Repeat("a", 32)
		}
		if key == "TAU_SYNC_IDLE_TIMEOUT" {
			return "1s"
		}
		return ""
	})
	if err == nil {
		t.Fatal("heartbeat exceeds idle timeout")
	}
}
