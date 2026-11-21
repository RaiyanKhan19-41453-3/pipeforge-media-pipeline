// Package config reads all service configuration from environment variables.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

func Get(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func MustGet(key string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	panic("missing required environment variable: " + key)
}

func GetInt(key string, def int) int {
	v, err := strconv.Atoi(Get(key, ""))
	if err != nil {
		return def
	}
	return v
}

func GetInt64(key string, def int64) int64 {
	v, err := strconv.ParseInt(Get(key, ""), 10, 64)
	if err != nil {
		return def
	}
	return v
}

func GetBool(key string, def bool) bool {
	v, err := strconv.ParseBool(Get(key, ""))
	if err != nil {
		return def
	}
	return v
}

func GetDuration(key string, def time.Duration) time.Duration {
	v, err := time.ParseDuration(Get(key, ""))
	if err != nil {
		return def
	}
	return v
}

func CSV(key string, def string) []string {
	parts := strings.Split(Get(key, def), ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
