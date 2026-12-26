package pgxrepl

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// Connector wraps a replication connection: starts replication for a slot,
// sends periodic standby status updates, and receives backend messages.
type Connector struct {
	conn           *pgconn.PgConn
	deadline       time.Time
	position       pglogrepl.LSN
	statusInterval time.Duration
	protoVersion   uint
	startLSN       pglogrepl.LSN
}

func publicationArg(publication string) string {
	sanitized := pgx.Identifier{publication}.Sanitize()
	escaped := strings.ReplaceAll(sanitized, "'", "''")
	return fmt.Sprintf("publication_names '%s'", escaped)
}

// Start begins streaming from the configured start LSN (or 0 to resume from the
// slot's confirmed flush position) for the given slot and publication.
func (x *Connector) Start(ctx context.Context, slot, publication string) error {
	if x == nil || x.conn == nil {
		return errors.New("pgxrepl: replication connection is nil")
	}
	if slot == "" {
		return errors.New("pgxrepl: slot name is empty")
	}
	if publication == "" {
		return errors.New("pgxrepl: publication name is empty")
	}

	protoVersion := x.protoVersion
	if protoVersion == 0 {
		protoVersion = defaultProtoVersion
	}

	options := pglogrepl.StartReplicationOptions{
		PluginArgs: []string{
			fmt.Sprintf("proto_version '%d'", protoVersion),
			publicationArg(publication),
		},
	}

	// Pass startLSN (default 0) so Postgres streams from the slot's own restart_lsn.
	// For logical slots the server ignores any LSN before the slot's
	// confirmed flush position, and starting at 0 ensures we don't skip
	// past pending WAL after the slot was created.
	if err := pglogrepl.StartReplication(ctx, x.conn, slot, x.startLSN, options); err != nil {
		return err
	}

	return nil
}

// Status sends a StandbyStatusUpdate when the keepalive deadline passes.
func (x *Connector) Status(ctx context.Context) error {
	if x == nil || x.conn == nil {
		return errors.New("pgxrepl: replication connection is nil")
	}

	if time.Now().After(x.deadline) {
		output := pglogrepl.StandbyStatusUpdate{
			WALWritePosition: x.position,
			WALFlushPosition: x.position,
			WALApplyPosition: x.position,
		}

		if err := pglogrepl.SendStandbyStatusUpdate(ctx, x.conn, output); err != nil {
			return err
		}

		interval := x.statusInterval
		if interval <= 0 {
			interval = defaultStatusInterval
		}
		x.deadline = time.Now().Add(interval)
	}

	return nil
}

// Ack advances the position reported back to the primary. The next Status
// call will send it as the confirmed flush LSN.
func (x *Connector) Ack(lsn pglogrepl.LSN) {
	if x == nil {
		return
	}
	if lsn > x.position {
		x.position = lsn
	}
}

// Receive reads the next backend message, respecting the keepalive deadline
// when one has been scheduled.
func (x *Connector) Receive(ctx context.Context) (pgproto3.BackendMessage, error) {
	if x == nil || x.conn == nil {
		return nil, errors.New("pgxrepl: replication connection is nil")
	}

	if !x.deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, x.deadline)
		defer cancel()
	}

	message, err := x.conn.ReceiveMessage(ctx)
	if err != nil {
		return nil, err
	}

	if response, ok := message.(*pgproto3.ErrorResponse); ok {
		return nil, pgconn.ErrorResponseToPgError(response)
	}

	return message, nil
}
