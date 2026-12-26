package pgxrepl

import (
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
)

const (
	defaultStatusInterval = 10 * time.Second
	defaultProtoVersion   = 1
)

// Option configures a [Broker].
type Option func(*config)

type config struct {
	slot                  string
	publication           string
	statusInterval        time.Duration
	protoVersion          uint
	startLSN              pglogrepl.LSN
	logger                *slog.Logger
	ignoreUnknownMessages bool
}

func defaultConfig() *config {
	return &config{
		statusInterval: defaultStatusInterval,
		protoVersion:   defaultProtoVersion,
	}
}

func newConfig(opts ...Option) *config {
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithSlot sets the logical replication slot name (see [CreateSlot]).
func WithSlot(slot string) Option {
	return func(c *config) {
		c.slot = slot
	}
}

// WithPublication sets the publication name (see [CreatePublication]).
func WithPublication(publication string) Option {
	return func(c *config) {
		c.publication = publication
	}
}

// WithStatusInterval sets how often standby status updates are sent to the
// server. Values <= 0 are ignored. Defaults to 10s.
func WithStatusInterval(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.statusInterval = d
		}
	}
}

// WithProtoVersion sets the pgoutput protocol version sent in
// START_REPLICATION. Values == 0 are ignored. Defaults to 1.
func WithProtoVersion(version uint) Option {
	return func(c *config) {
		if version > 0 {
			c.protoVersion = version
		}
	}
}

// WithStartLSN sets the starting WAL LSN passed to START_REPLICATION.
// Defaults to 0 (resume from the slot's confirmed flush position).
func WithStartLSN(lsn pglogrepl.LSN) Option {
	return func(c *config) {
		c.startLSN = lsn
	}
}

// WithLogger sets an optional [*slog.Logger] for replication lifecycle and
// keepalive diagnostics. Nil values are ignored.
func WithLogger(logger *slog.Logger) Option {
	return func(c *config) {
		if logger != nil {
			c.logger = logger
		}
	}
}

// WithIgnoreUnknownMessages controls whether unsupported pgoutput message types
// are silently skipped instead of aborting [Broker.Run]. Defaults to false.
func WithIgnoreUnknownMessages(ignore bool) Option {
	return func(c *config) {
		c.ignoreUnknownMessages = ignore
	}
}

// DropSlotOption configures [DropSlot].
type DropSlotOption func(*dropSlotConfig)

type dropSlotConfig struct {
	wait bool
}

func newDropSlotConfig(opts ...DropSlotOption) *dropSlotConfig {
	cfg := &dropSlotConfig{wait: true}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithWait controls whether [DropSlot] waits until the slot becomes inactive
// before dropping it. Defaults to true.
func WithWait(wait bool) DropSlotOption {
	return func(c *dropSlotConfig) {
		c.wait = wait
	}
}
