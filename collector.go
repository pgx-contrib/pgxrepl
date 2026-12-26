package pgxrepl

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// ErrUnchangedToast is returned by Row.Scan and Row.Values when a column
// carries pgoutput's unchanged TOASTed sentinel ('u'), preventing it from
// being silently decoded as SQL NULL.
var ErrUnchangedToast = errors.New("pgxrepl: column is an unchanged TOASTed value")

// Handler receives decoded replication events. Every method is called in
// WAL order on a single goroutine. Returning a non-nil error aborts the
// broker loop; the slot's confirmed LSN is only advanced after HandleCommit
// returns nil, so a failed event replays on restart.
//
// Embed [NoopHandler] to implement only the event methods you need.
type Handler interface {
	HandleBegin(ctx context.Context, op *BeginOperation) error
	HandleCommit(ctx context.Context, op *CommitOperation) error
	HandleInsert(ctx context.Context, op *InsertOperation) error
	HandleUpdate(ctx context.Context, op *UpdateOperation) error
	HandleDelete(ctx context.Context, op *DeleteOperation) error
	HandleTruncate(ctx context.Context, op *TruncateOperation) error
}

var _ Handler = (*NoopHandler)(nil)

// NoopHandler is an embeddable [Handler] whose methods are no-ops returning nil.
type NoopHandler struct{}

// HandleBegin implements [Handler].
func (NoopHandler) HandleBegin(context.Context, *BeginOperation) error { return nil }

// HandleCommit implements [Handler].
func (NoopHandler) HandleCommit(context.Context, *CommitOperation) error { return nil }

// HandleInsert implements [Handler].
func (NoopHandler) HandleInsert(context.Context, *InsertOperation) error { return nil }

// HandleUpdate implements [Handler].
func (NoopHandler) HandleUpdate(context.Context, *UpdateOperation) error { return nil }

// HandleDelete implements [Handler].
func (NoopHandler) HandleDelete(context.Context, *DeleteOperation) error { return nil }

// HandleTruncate implements [Handler].
func (NoopHandler) HandleTruncate(context.Context, *TruncateOperation) error { return nil }

// BeginOperation marks the start of a transaction.
type BeginOperation struct {
	XID        uint32
	FinalLSN   pglogrepl.LSN
	CommitTime time.Time
}

// CommitOperation marks the end of a transaction. The broker advances the
// replication slot to TransactionEndLSN after the handler returns nil.
type CommitOperation struct {
	CommitLSN         pglogrepl.LSN
	TransactionEndLSN pglogrepl.LSN
	CommitTime        time.Time
}

// InsertOperation represents a single row insert.
type InsertOperation struct {
	TableName pgx.Identifier
	NewRow    pgx.CollectableRow
}

// UpdateOperation represents a single row update. OldRow is nil unless the
// table has REPLICA IDENTITY FULL or an explicit replica identity index.
type UpdateOperation struct {
	TableName pgx.Identifier
	NewRow    pgx.CollectableRow
	OldRow    pgx.CollectableRow
}

// DeleteOperation represents a single row delete. OldRow contains the key
// columns (or all columns under REPLICA IDENTITY FULL).
type DeleteOperation struct {
	TableName pgx.Identifier
	OldRow    pgx.CollectableRow
}

// TruncateOperation represents a TRUNCATE affecting one or more tables.
type TruncateOperation struct {
	TableNames      []pgx.Identifier
	Cascade         bool
	RestartIdentity bool
}

// Collector decodes pgoutput WAL payloads into handler calls.
type Collector struct {
	relations             map[uint32]*pglogrepl.RelationMessage
	registry              *pgtype.Map
	handler               Handler
	ignoreUnknownMessages bool
}

// Collect parses a WAL payload and dispatches to the handler.
func (x *Collector) Collect(ctx context.Context, data []byte) error {
	if x == nil {
		return errors.New("pgxrepl: collector is nil")
	}
	if x.handler == nil {
		return errors.New("pgxrepl: handler is nil")
	}
	if x.relations == nil {
		x.relations = map[uint32]*pglogrepl.RelationMessage{}
	}
	if x.registry == nil {
		x.registry = pgtype.NewMap()
	}

	payload, err := pglogrepl.Parse(data)
	if err != nil {
		return err
	}

	switch m := payload.(type) {
	case *pglogrepl.RelationMessage:
		x.relations[m.RelationID] = m
	case *pglogrepl.BeginMessage:
		return x.handler.HandleBegin(ctx, &BeginOperation{
			XID:        m.Xid,
			FinalLSN:   m.FinalLSN,
			CommitTime: m.CommitTime,
		})
	case *pglogrepl.CommitMessage:
		return x.handler.HandleCommit(ctx, &CommitOperation{
			CommitLSN:         m.CommitLSN,
			TransactionEndLSN: m.TransactionEndLSN,
			CommitTime:        m.CommitTime,
		})
	case *pglogrepl.InsertMessage:
		relation, err := x.relation(m.RelationID)
		if err != nil {
			return err
		}
		return x.handler.HandleInsert(ctx, &InsertOperation{
			TableName: pgx.Identifier{relation.Namespace, relation.RelationName},
			NewRow:    x.row(relation, m.Tuple),
		})
	case *pglogrepl.UpdateMessage:
		relation, err := x.relation(m.RelationID)
		if err != nil {
			return err
		}
		return x.handler.HandleUpdate(ctx, &UpdateOperation{
			TableName: pgx.Identifier{relation.Namespace, relation.RelationName},
			NewRow:    x.row(relation, m.NewTuple),
			OldRow:    x.row(relation, m.OldTuple),
		})
	case *pglogrepl.DeleteMessage:
		relation, err := x.relation(m.RelationID)
		if err != nil {
			return err
		}
		return x.handler.HandleDelete(ctx, &DeleteOperation{
			TableName: pgx.Identifier{relation.Namespace, relation.RelationName},
			OldRow:    x.row(relation, m.OldTuple),
		})
	case *pglogrepl.TruncateMessage:
		names := make([]pgx.Identifier, 0, len(m.RelationIDs))
		for _, id := range m.RelationIDs {
			relation, err := x.relation(id)
			if err != nil {
				return err
			}
			names = append(names, pgx.Identifier{relation.Namespace, relation.RelationName})
		}
		return x.handler.HandleTruncate(ctx, &TruncateOperation{
			TableNames:      names,
			Cascade:         m.Option&pglogrepl.TruncateOptionCascade != 0,
			RestartIdentity: m.Option&pglogrepl.TruncateOptionRestartIdentity != 0,
		})
	case *pglogrepl.TypeMessage, *pglogrepl.OriginMessage:
		// Not exposed to the handler; see README non-goals.
	default:
		if x.ignoreUnknownMessages {
			return nil
		}
		return fmt.Errorf("pgxrepl: unsupported pgoutput message: %T", m)
	}

	return nil
}

func (x *Collector) relation(id uint32) (*pglogrepl.RelationMessage, error) {
	relation, ok := x.relations[id]
	if !ok {
		return nil, fmt.Errorf("pgxrepl: relation %d not found", id)
	}
	return relation, nil
}

func (x *Collector) row(relation *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) *Row {
	if tuple == nil {
		return nil
	}
	return &Row{metadata: tuple, relation: relation, registry: x.registry}
}

var _ pgx.CollectableRow = (*Row)(nil)

// Row adapts a pgoutput TupleData to pgx.CollectableRow, so handlers can
// decode replicated values with pgx.RowTo / pgx.RowToStructByName.
type Row struct {
	metadata *pglogrepl.TupleData
	relation *pglogrepl.RelationMessage
	registry *pgtype.Map
}

// IsUnchangedToast reports whether the column at index carries pgoutput's
// unchanged TOASTed value sentinel ('u').
func (r *Row) IsUnchangedToast(index int) bool {
	if r == nil || r.metadata == nil || index < 0 || index >= len(r.metadata.Columns) {
		return false
	}
	return r.metadata.Columns[index].DataType == pglogrepl.TupleDataTypeToast
}

// Values implements pgx.CollectableRow.
func (r *Row) Values() ([]any, error) {
	if r == nil || r.metadata == nil {
		return nil, errors.New("pgxrepl: row is nil")
	}

	values := make([]any, len(r.metadata.Columns))
	if err := r.Scan(values...); err != nil {
		return nil, err
	}
	return values, nil
}

// RawValues implements pgx.CollectableRow.
func (r *Row) RawValues() [][]byte {
	if r == nil || r.metadata == nil {
		return nil
	}

	values := make([][]byte, len(r.metadata.Columns))
	for index, column := range r.metadata.Columns {
		switch column.DataType {
		case pglogrepl.TupleDataTypeNull, pglogrepl.TupleDataTypeToast:
			values[index] = nil
		default:
			values[index] = column.Data
		}
	}
	return values
}

// FieldDescriptions implements pgx.CollectableRow.
func (r *Row) FieldDescriptions() []pgconn.FieldDescription {
	if r == nil || r.metadata == nil || r.relation == nil {
		return nil
	}

	n := min(len(r.metadata.Columns), len(r.relation.Columns))
	fields := make([]pgconn.FieldDescription, 0, n)
	for index := 0; index < n; index++ {
		column := r.relation.Columns[index]
		format := int16(pgtype.TextFormatCode)
		if r.metadata.Columns[index].DataType == pglogrepl.TupleDataTypeBinary {
			format = pgtype.BinaryFormatCode
		}
		fields = append(fields, pgconn.FieldDescription{
			Name:         column.Name,
			DataTypeOID:  column.DataType,
			TypeModifier: column.TypeModifier,
			TableOID:     r.relation.RelationID,
			Format:       format,
		})
	}
	return fields
}

// Scan implements pgx.CollectableRow.
func (r *Row) Scan(values ...any) error {
	if r == nil || r.metadata == nil {
		return errors.New("pgxrepl: row is nil")
	}

	for index, column := range r.metadata.Columns {
		if column.DataType == pglogrepl.TupleDataTypeToast {
			name := ""
			if r.relation != nil && index < len(r.relation.Columns) {
				name = r.relation.Columns[index].Name
			}
			return fmt.Errorf("%w: column %q (index %d)", ErrUnchangedToast, name, index)
		}
	}

	return pgx.ScanRow(r.registry, r.FieldDescriptions(), r.RawValues(), values...)
}
