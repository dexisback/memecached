//this holds the server config .
//holds structs, port, memory limit, node role, pool assignment, warmup settings

package server

import (
	"errors"
	"time"
)

type Config struct {
	Addr    string
	TCPPort int
	UDPPort int

	MaxMemBytes int

	Role string

	PoolNames []string

	WindowSize int
	ConfigPath string

	ColdCluster string
	WarmupDur   time.Duration
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() Config {
	return Config{
		Addr:        "0.0.0.0",
		TCPPort:     11211,
		UDPPort:     11211,
		MaxMemBytes: 64 * 1024 * 1024,
		Role:        "node",
		WindowSize:  16,
		WarmupDur:   1 * time.Hour,
	}
}

// some validation:
func (c *Config) Validate() error {
	if c.TCPPort < 1 || c.TCPPort > 65535 {
		return errors.New("invalid TCP port")
	}
	if c.MaxMemBytes < 1024 {
		return errors.New("max memory too small")
	}
	if c.Role != "node" && c.Role != "router" {
		return errors.New("role must be node or router")
	}
	return nil
}
