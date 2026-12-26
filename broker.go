// Package pgxrepl provides a logical replication consumer for pgx v5 using the
// PostgreSQL pgoutput protocol.
package pgxrepl

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
)

// Broker runs the replication loop. It starts streaming from a logical
// replication slot using a publication, decodes WAL payloads, and dispatches
// them to a [Handler].
//
// The slot's confirmed flush LSN advances only after [Handler.HandleCommit]
// returns nil, so a failed transaction replays on restart.
type Broker struct {
	conn    *pgconn.PgConn
	handler Handler
	config  *config
}

// NewBroker creates a new [Broker] configured with opts.
func NewBroker(conn *pgconn.PgConn, handler Handler, opts ...Option) *Broker {
	return &Broker{
		conn:    conn,
		handler: handler,
		config:  newConfig(opts...),
	}
}

func (x *Broker) cfg() *config {
	if x.config != nil {
		return x.config
	}
	return defaultConfig()
}

// Run blocks until ctx is canceled or a handler/connection error occurs.
func (x *Broker) Run(ctx context.Context) error {
	if x == nil {
		return errors.New("pgxrepl: broker is nil")
	}
	if x.conn == nil {
		return errors.New("pgxrepl: replication connection is nil")
	}
	if x.handler == nil {
		return errors.New("pgxrepl: handler is nil")
	}

	cfg := x.cfg()
	if cfg.slot == "" {
		return errors.New("pgxrepl: slot name is empty")
	}
	if cfg.publication == "" {
		return errors.New("pgxrepl: publication name is empty")
	}

	ack := &ackingHandler{Handler: x.handler}

	collector := &Collector{
		handler:               ack,
		relations:             map[uint32]*pglogrepl.RelationMessage{},
		registry:              pgtype.NewMap(),
		ignoreUnknownMessages: cfg.ignoreUnknownMessages,
	}

	connector := &Connector{
		conn:           x.conn,
		statusInterval: cfg.statusInterval,
		protoVersion:   cfg.protoVersion,
		startLSN:       cfg.startLSN,
	}
	ack.connector = connector

	if err := connector.Start(ctx, cfg.slot, cfg.publication); err != nil {
		return err
	}

	if cfg.logger != nil {
		cfg.logger.InfoContext(ctx, "pgxrepl: started logical replication",
			"slot", cfg.slot,
			"publication", cfg.publication,
			"proto_version", cfg.protoVersion,
			"start_lsn", cfg.startLSN.String(),
		)
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := connector.Status(ctx); err != nil {
			return err
		}

		message, err := connector.Receive(ctx)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case pgconn.Timeout(err):
			continue
		case err != nil:
			return err
		}

		payload, ok := message.(*pgproto3.CopyData)
		if !ok || len(payload.Data) == 0 {
			continue
		}

		switch payload.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			info, err := pglogrepl.ParsePrimaryKeepaliveMessage(payload.Data[1:])
			if err != nil {
				return err
			}
			if info.ReplyRequested {
				connector.deadline = time.Time{}
			}
		case pglogrepl.XLogDataByteID:
			data, err := pglogrepl.ParseXLogData(payload.Data[1:])
			if err != nil {
				return err
			}
			if err = collector.Collect(ctx, data.WALData); err != nil {
				return err
			}
		}
	}
}

// ackingHandler wraps the user's Handler and advances the connector's
// confirmed LSN after each successful HandleCommit.
type ackingHandler struct {
	Handler
	connector *Connector
}

func (h *ackingHandler) HandleCommit(ctx context.Context, op *CommitOperation) error {
	if err := h.Handler.HandleCommit(ctx, op); err != nil {
		return err
	}
	h.connector.Ack(op.TransactionEndLSN)
	return nil
}
