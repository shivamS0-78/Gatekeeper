package config

import (
	"os"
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

type Route struct {
	Path              string          `yaml:"path"`
	Upstreams         []string        `yaml:"upstreams"`
	StripPrefix       bool            `yaml:"strip_prefix"`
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

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)

	if err != nil {
		return nil, err
	}

	var config Config

	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, err
	}
	config.applyDefaults()
	return &config, nil
}
