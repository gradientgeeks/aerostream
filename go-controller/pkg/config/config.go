package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

// ControllerConfig holds all tunables for an AeroMQ controller node.
// Values are loaded from a TOML file and then selectively overridden by
// explicit CLI flags in cmd/controller/main.go.
type ControllerConfig struct {
	NodeID    string `toml:"node_id"`
	RaftAddr  string `toml:"raft_addr"`
	GRPCAddr  string `toml:"grpc_addr"`
	HTTPAddr  string `toml:"http_addr"`
	DataDir   string `toml:"data_dir"`
	Bootstrap bool   `toml:"bootstrap"`
	Join      string `toml:"join"`

	Raft    RaftConfig    `toml:"raft"`
	Cluster ClusterConfig `toml:"cluster"`
	TLS     TLSConfig     `toml:"tls"`
	Auth    AuthConfig    `toml:"auth"`
	HTTP    HTTPConfig    `toml:"http"`
}

// RaftConfig holds the hashicorp/raft timing parameters (milliseconds).
type RaftConfig struct {
	HeartbeatTimeoutMs   int `toml:"heartbeat_timeout_ms"`
	ElectionTimeoutMs    int `toml:"election_timeout_ms"`
	LeaderLeaseTimeoutMs int `toml:"leader_lease_timeout_ms"`
	CommitTimeoutMs      int `toml:"commit_timeout_ms"`
}

// ClusterConfig holds broker failure-detection and ISR tunables.
type ClusterConfig struct {
	// How often the leader runs the inactive-broker cleanup sweep.
	FailureDetectionIntervalMs int `toml:"failure_detection_interval_ms"`
	// A broker is marked inactive if no heartbeat is seen within this window.
	BrokerInactiveTimeoutMs int `toml:"broker_inactive_timeout_ms"`
	// A consumer group member is evicted if no heartbeat is seen within this window.
	GroupSessionTimeoutMs int `toml:"group_session_timeout_ms"`
	// Max offset lag for a replica to remain in the ISR.
	ReplicaLagTolerance int64 `toml:"replica_lag_tolerance"`
}

// TLSConfig configures TLS for the gRPC or HTTP control plane.
type TLSConfig struct {
	Enabled  bool   `toml:"enabled"`
	CertFile string `toml:"cert_file"`
	KeyFile  string `toml:"key_file"`
	// CAFile, when set, enables mTLS: clients must present a cert signed by this CA.
	CAFile string `toml:"ca_file"`
}

// AuthConfig configures authentication for gRPC and HTTP REST APIs.
type AuthConfig struct {
	// Token, when non-empty, is required in the "authorization" metadata of
	// every gRPC request and accepted as a static Bearer token on HTTP requests.
	Token string `toml:"token"`
	// Enabled explicitly turns on HTTP REST authentication & ACL enforcement.
	// Authentication is also enabled automatically when Token or JWTSecret is non-empty.
	Enabled bool `toml:"enabled"`
	// JWTSecret is the HMAC-SHA256 signing key for /api/auth/login JWT tokens.
	JWTSecret string `toml:"jwt_secret"`
	// TokenTTLSeconds is the lifetime of issued JWT tokens (default: 86400).
	TokenTTLSeconds int `toml:"token_ttl_seconds"`
	// AdminPassword, when set, initializes the "admin" user password hash on startup.
	AdminPassword string `toml:"admin_password"`
}

// HTTPConfig configures HTTP REST API security and transport settings.
type HTTPConfig struct {
	// CORSAllowedOrigins lists allowed Origin values (empty defaults to "*" for local dev).
	CORSAllowedOrigins []string `toml:"cors_allowed_origins"`
	// MaxBodyBytes caps incoming HTTP request body size (default: 10 MiB).
	MaxBodyBytes int64 `toml:"max_body_bytes"`
	// TLS enables optional HTTPS on the HTTP control API server.
	TLS TLSConfig `toml:"tls"`
}

// IsHTTPEnabled reports whether HTTP REST authentication should be enforced.
func (a AuthConfig) IsHTTPEnabled() bool {
	return a.Enabled || a.Token != "" || a.JWTSecret != ""
}

// TokenTTL returns the configured JWT lifetime, defaulting to 24 hours.
func (a AuthConfig) TokenTTL() time.Duration {
	if a.TokenTTLSeconds <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(a.TokenTTLSeconds) * time.Second
}

// Default returns a configuration with production-sane defaults.
func Default() ControllerConfig {
	return ControllerConfig{
		NodeID:   "node1",
		RaftAddr: "127.0.0.1:7001",
		GRPCAddr: "127.0.0.1:8001",
		HTTPAddr: "127.0.0.1:9001",
		Raft: RaftConfig{
			HeartbeatTimeoutMs:   1000,
			ElectionTimeoutMs:    1000,
			LeaderLeaseTimeoutMs: 500,
			CommitTimeoutMs:      50,
		},
		Cluster: ClusterConfig{
			FailureDetectionIntervalMs: 3000,
			BrokerInactiveTimeoutMs:    8000,
			GroupSessionTimeoutMs:      30000,
			ReplicaLagTolerance:        10,
		},
		Auth: AuthConfig{
			TokenTTLSeconds: 86400,
		},
		HTTP: HTTPConfig{
			MaxBodyBytes: 10 << 20, // 10 MiB
		},
	}
}

// Load reads configuration from a TOML file, starting from Default() so any
// keys omitted in the file keep their default values. An empty path returns
// the defaults unchanged. Environment variable overrides are applied afterwards.
func Load(path string) (ControllerConfig, error) {
	cfg := Default()
	if path != "" {
		if _, err := toml.DecodeFile(path, &cfg); err != nil {
			return cfg, fmt.Errorf("failed to load config file %q: %w", path, err)
		}
	}
	cfg.ApplyEnv()
	return cfg, nil
}

// ApplyEnv applies optional environment variable overrides onto cfg.
func (c *ControllerConfig) ApplyEnv() {
	if v := os.Getenv("AEROSTREAM_AUTH_TOKEN"); v != "" {
		c.Auth.Token = v
	}
	if v := os.Getenv("AEROSTREAM_AUTH_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			c.Auth.Enabled = b
		}
	}
	if v := os.Getenv("AEROSTREAM_JWT_SECRET"); v != "" {
		c.Auth.JWTSecret = v
	}
	if v := os.Getenv("AEROSTREAM_ADMIN_PASSWORD"); v != "" {
		c.Auth.AdminPassword = v
	}
	if v := os.Getenv("AEROSTREAM_CORS_ORIGINS"); v != "" {
		parts := strings.Split(v, ",")
		origins := make([]string, 0, len(parts))
		for _, p := range parts {
			if tr := strings.TrimSpace(p); tr != "" {
				origins = append(origins, tr)
			}
		}
		if len(origins) > 0 {
			c.HTTP.CORSAllowedOrigins = origins
		}
	}
	if v := os.Getenv("AEROSTREAM_HTTP_MAX_BODY_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			c.HTTP.MaxBodyBytes = n
		}
	}
	if v := os.Getenv("AEROSTREAM_HTTP_TLS_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			c.HTTP.TLS.Enabled = b
		}
	}
	if v := os.Getenv("AEROSTREAM_HTTP_TLS_CERT"); v != "" {
		c.HTTP.TLS.CertFile = v
	}
	if v := os.Getenv("AEROSTREAM_HTTP_TLS_KEY"); v != "" {
		c.HTTP.TLS.KeyFile = v
	}
	if v := os.Getenv("AEROSTREAM_HTTP_TLS_CA"); v != "" {
		c.HTTP.TLS.CAFile = v
	}
}

// Helper accessors converting millisecond fields to time.Duration.

func (r RaftConfig) HeartbeatTimeout() time.Duration {
	return time.Duration(r.HeartbeatTimeoutMs) * time.Millisecond
}
func (r RaftConfig) ElectionTimeout() time.Duration {
	return time.Duration(r.ElectionTimeoutMs) * time.Millisecond
}
func (r RaftConfig) LeaderLeaseTimeout() time.Duration {
	return time.Duration(r.LeaderLeaseTimeoutMs) * time.Millisecond
}
func (r RaftConfig) CommitTimeout() time.Duration {
	return time.Duration(r.CommitTimeoutMs) * time.Millisecond
}

func (c ClusterConfig) FailureDetectionInterval() time.Duration {
	return time.Duration(c.FailureDetectionIntervalMs) * time.Millisecond
}
func (c ClusterConfig) BrokerInactiveTimeout() time.Duration {
	return time.Duration(c.BrokerInactiveTimeoutMs) * time.Millisecond
}
func (c ClusterConfig) GroupSessionTimeout() time.Duration {
	if c.GroupSessionTimeoutMs <= 0 {
		return 30 * time.Second
	}
	return time.Duration(c.GroupSessionTimeoutMs) * time.Millisecond
}
