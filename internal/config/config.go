package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type ServerConfig struct {
	Port              int           `yaml:"port"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
}

type HealthCheckConfig struct {
	Interval time.Duration `yaml:"interval"`
	Timeout  time.Duration `yaml:"timeout"`
}

type UpstreamTimeoutConfig struct {
	Dial           time.Duration `yaml:"dial"`
	TLSHandshake   time.Duration `yaml:"tls_handshake"`
	ResponseHeader time.Duration `yaml:"response_header"`
	Request        time.Duration `yaml:"request"`
}

type StreamingConfig struct {
	IdleTimeout time.Duration `yaml:"idle_timeout"`
	MaxDuration time.Duration `yaml:"max_duration"`
}

type AuthConfig struct {
	APIKeys map[string]string `yaml:"api_keys"`
}

type Route struct {
	Path              string          `yaml:"path"`
	Upstreams         []string        `yaml:"upstreams"`
	StripPrefix       bool            `yaml:"strip_prefix"`
	AuthRequired      bool            `yaml:"auth_required"`
	Retries           int             `yaml:"retries"`
	RetryBackoff      time.Duration   `yaml:"retry_backoff"`
	MaxRetryBackoff   time.Duration   `yaml:"max_retry_backoff"`
	RetryableStatuses []int           `yaml:"retryable_statuses"`
	Timeout           time.Duration   `yaml:"timeout"`
	Streaming         StreamingConfig `yaml:"streaming"`
}

type Config struct {
	Server          ServerConfig          `yaml:"server"`
	HealthCheck     HealthCheckConfig     `yaml:"health_check"`
	UpstreamTimeout UpstreamTimeoutConfig `yaml:"upstream_timeout"`
	Auth            AuthConfig            `yaml:"auth"`
	Routes          []Route               `yaml:"routes"`
}

func (c *Config) applyDefaults() {
	if c.Server.Port <= 0 {
		c.Server.Port = 8080
	}
	if c.Server.ReadHeaderTimeout <= 0 {
		c.Server.ReadHeaderTimeout = 10 * time.Second
	}
	if c.Server.ShutdownTimeout <= 0 {
		c.Server.ShutdownTimeout = 10 * time.Second
	}
	if c.HealthCheck.Interval <= 0 {
		c.HealthCheck.Interval = 5 * time.Second
	}
	if c.HealthCheck.Timeout <= 0 {
		c.HealthCheck.Timeout = 2 * time.Second
	}
	if c.UpstreamTimeout.Dial <= 0 {
		c.UpstreamTimeout.Dial = 5 * time.Second
	}
	if c.UpstreamTimeout.TLSHandshake <= 0 {
		c.UpstreamTimeout.TLSHandshake = 5 * time.Second
	}
	if c.UpstreamTimeout.ResponseHeader <= 0 {
		c.UpstreamTimeout.ResponseHeader = 10 * time.Second
	}
	if c.UpstreamTimeout.Request <= 0 {
		c.UpstreamTimeout.Request = 15 * time.Second
	}
	for i := range c.Routes {
		if c.Routes[i].Streaming.IdleTimeout <= 0 {
			c.Routes[i].Streaming.IdleTimeout = 60 * time.Second
		}
	}
}

func (c *Config) Validate() error {
	if c.Server.Port < 0 || c.Server.Port > 65535 {
		return fmt.Errorf("invalid server.port %d: must be between 1 and 65535", c.Server.Port)
	}
	if c.Server.ReadHeaderTimeout < 0 || c.Server.ShutdownTimeout < 0 {
		return errors.New("server timeouts cannot be negative")
	}
	if c.HealthCheck.Interval < 0 || c.HealthCheck.Timeout < 0 {
		return errors.New("health_check durations cannot be negative")
	}
	if c.UpstreamTimeout.Dial < 0 || c.UpstreamTimeout.TLSHandshake < 0 ||
		c.UpstreamTimeout.ResponseHeader < 0 || c.UpstreamTimeout.Request < 0 {
		return errors.New("upstream_timeout durations cannot be negative")
	}

	for key, clientID := range c.Auth.APIKeys {
		if strings.TrimSpace(key) == "" || strings.TrimSpace(clientID) == "" {
			return errors.New("auth.api_keys entries must have non-empty key and client_id")
		}
	}

	seenPaths := make(map[string]struct{}, len(c.Routes))
	for i, r := range c.Routes {
		if r.Path == "" || !strings.HasPrefix(r.Path, "/") {
			return fmt.Errorf("route[%d]: path %q must start with '/'", i, r.Path)
		}
		if _, exists := seenPaths[r.Path]; exists {
			return fmt.Errorf("route[%d]: duplicate path %q", i, r.Path)
		}
		seenPaths[r.Path] = struct{}{}

		if len(r.Upstreams) == 0 {
			return fmt.Errorf("route %q: at least one upstream is required", r.Path)
		}
		for _, rawURL := range r.Upstreams {
			u, err := url.Parse(rawURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return fmt.Errorf("route %q: invalid upstream URL %q", r.Path, rawURL)
			}
		}
		if r.Retries < 0 {
			return fmt.Errorf("route %q: retries cannot be negative", r.Path)
		}
		if r.RetryBackoff < 0 || r.MaxRetryBackoff < 0 || r.Timeout < 0 ||
			r.Streaming.IdleTimeout < 0 || r.Streaming.MaxDuration < 0 {
			return fmt.Errorf("route %q: durations cannot be negative", r.Path)
		}
		for _, status := range r.RetryableStatuses {
			if status < 100 || status > 599 {
				return fmt.Errorf("route %q: invalid HTTP status %d in retryable_statuses", r.Path, status)
			}
		}
	}
	return nil
}

func (c *Config) loadEnvAPIKeys() error {
	raw := strings.TrimSpace(os.Getenv("API_KEYS"))
	if raw == "" {
		return nil
	}
	if c.Auth.APIKeys == nil {
		c.Auth.APIKeys = make(map[string]string)
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		key, clientID, ok := strings.Cut(entry, ":")
		if !ok {
			return fmt.Errorf("invalid API_KEYS entry %q: expected key:client_id", entry)
		}
		key = strings.TrimSpace(key)
		clientID = strings.TrimSpace(clientID)
		if key == "" || clientID == "" {
			return fmt.Errorf("invalid API_KEYS entry %q: empty key or client_id", entry)
		}
		c.Auth.APIKeys[key] = clientID
	}
	return nil
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)

	if err != nil {
		return nil, err
	}

	var config Config

	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, err
	}
	if err := config.loadEnvAPIKeys(); err != nil {
		return nil, err
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	config.applyDefaults()
	return &config, nil
}
