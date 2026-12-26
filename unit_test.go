package pgxrepl

import (
	"context"
	"encoding/binary"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

type spyHandler struct {
	begins    []*BeginOperation
	commits   []*CommitOperation
	inserts   []*InsertOperation
	updates   []*UpdateOperation
	deletes   []*DeleteOperation
	truncates []*TruncateOperation
}

func (s *spyHandler) HandleBegin(_ context.Context, op *BeginOperation) error {
	s.begins = append(s.begins, op)
	return nil
}
func (s *spyHandler) HandleCommit(_ context.Context, op *CommitOperation) error {
	s.commits = append(s.commits, op)
	return nil
}
func (s *spyHandler) HandleInsert(_ context.Context, op *InsertOperation) error {
	s.inserts = append(s.inserts, op)
	return nil
}
func (s *spyHandler) HandleUpdate(_ context.Context, op *UpdateOperation) error {
	s.updates = append(s.updates, op)
	return nil
}
func (s *spyHandler) HandleDelete(_ context.Context, op *DeleteOperation) error {
	s.deletes = append(s.deletes, op)
	return nil
}
func (s *spyHandler) HandleTruncate(_ context.Context, op *TruncateOperation) error {
	s.truncates = append(s.truncates, op)
	return nil
}

// encodeRelation builds a pgoutput RelationMessage ('R').
func encodeRelation(id uint32, ns, name string, cols []pglogrepl.RelationMessageColumn) []byte {
	var b []byte
	b = append(b, 'R')
	b = binary.BigEndian.AppendUint32(b, id)
	b = append(b, ns...)
	b = append(b, 0)
	b = append(b, name...)
	b = append(b, 0)
	b = append(b, 'f') // replica identity full
	b = binary.BigEndian.AppendUint16(b, uint16(len(cols)))
	for _, c := range cols {
		b = append(b, c.Flags)
		b = append(b, c.Name...)
		b = append(b, 0)
		b = binary.BigEndian.AppendUint32(b, c.DataType)
		b = binary.BigEndian.AppendUint32(b, uint32(c.TypeModifier))
	}
	return b
}

// encodeTuple appends a pgoutput TupleData block.
func encodeTuple(b []byte, cols []pglogrepl.TupleDataColumn) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(cols)))
	for _, c := range cols {
		b = append(b, c.DataType)
		if c.DataType == pglogrepl.TupleDataTypeText || c.DataType == pglogrepl.TupleDataTypeBinary {
			b = binary.BigEndian.AppendUint32(b, uint32(len(c.Data)))
			b = append(b, c.Data...)
		}
	}
	return b
}

func encodeBegin(finalLSN uint64, commitTime time.Time, xid uint32) []byte {
	var b []byte
	b = append(b, 'B')
	b = binary.BigEndian.AppendUint64(b, finalLSN)
	pgEpoch := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	b = binary.BigEndian.AppendUint64(b, uint64(commitTime.Sub(pgEpoch).Microseconds()))
	b = binary.BigEndian.AppendUint32(b, xid)
	return b
}

func encodeCommit(commitLSN, endLSN uint64, commitTime time.Time) []byte {
	var b []byte
	b = append(b, 'C')
	b = append(b, 0) // flags
	b = binary.BigEndian.AppendUint64(b, commitLSN)
	b = binary.BigEndian.AppendUint64(b, endLSN)
	pgEpoch := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	b = binary.BigEndian.AppendUint64(b, uint64(commitTime.Sub(pgEpoch).Microseconds()))
	return b
}

func encodeInsert(relID uint32, cols []pglogrepl.TupleDataColumn) []byte {
	var b []byte
	b = append(b, 'I')
	b = binary.BigEndian.AppendUint32(b, relID)
	b = append(b, 'N')
	return encodeTuple(b, cols)
}

func encodeUpdate(relID uint32, oldCols, newCols []pglogrepl.TupleDataColumn) []byte {
	var b []byte
	b = append(b, 'U')
	b = binary.BigEndian.AppendUint32(b, relID)
	if oldCols != nil {
		b = append(b, 'O')
		b = encodeTuple(b, oldCols)
	}
	b = append(b, 'N')
	return encodeTuple(b, newCols)
}

func encodeDelete(relID uint32, oldCols []pglogrepl.TupleDataColumn) []byte {
	var b []byte
	b = append(b, 'D')
	b = binary.BigEndian.AppendUint32(b, relID)
	b = append(b, 'O')
	return encodeTuple(b, oldCols)
}

func encodeTruncate(opts uint8, relIDs ...uint32) []byte {
	var b []byte
	b = append(b, 'T')
	b = binary.BigEndian.AppendUint32(b, uint32(len(relIDs)))
	b = append(b, opts)
	for _, id := range relIDs {
		b = binary.BigEndian.AppendUint32(b, id)
	}
	return b
}

var _ = Describe("Unit", func() {
	Describe("Broker validation and options", func() {
		ctx := context.Background()

		It("returns errors on nil receiver, nil Conn, nil Handler, or empty Slot/Publication", func() {
			var nilBroker *Broker
			Expect(nilBroker.Run(ctx)).To(MatchError(ContainSubstring("broker is nil")))

			b := NewBroker(nil, nil)
			Expect(b.Run(ctx)).To(MatchError(ContainSubstring("connection is nil")))

			b = NewBroker(&pgconn.PgConn{}, nil)
			Expect(b.Run(ctx)).To(MatchError(ContainSubstring("handler is nil")))

			b = NewBroker(&pgconn.PgConn{}, &spyHandler{})
			Expect(b.Run(ctx)).To(MatchError(ContainSubstring("slot name is empty")))

			b = NewBroker(&pgconn.PgConn{}, &spyHandler{}, WithSlot("s"))
			Expect(b.Run(ctx)).To(MatchError(ContainSubstring("publication name is empty")))
		})

		It("applies functional options and ignores nil/invalid option values", func() {
			logger := slog.Default()
			b := NewBroker(
				&pgconn.PgConn{},
				NoopHandler{},
				nil,
				WithSlot("slot1"),
				WithPublication("pub1"),
				WithStatusInterval(5*time.Second),
				WithStatusInterval(0),
				WithProtoVersion(2),
				WithProtoVersion(0),
				WithStartLSN(42),
				WithLogger(logger),
				WithLogger(nil),
				WithIgnoreUnknownMessages(true),
			)
			cfg := b.cfg()
			Expect(cfg.slot).To(Equal("slot1"))
			Expect(cfg.publication).To(Equal("pub1"))
			Expect(cfg.statusInterval).To(Equal(5 * time.Second))
			Expect(cfg.protoVersion).To(Equal(uint(2)))
			Expect(cfg.startLSN).To(Equal(pglogrepl.LSN(42)))
			Expect(cfg.logger).To(Equal(logger))
			Expect(cfg.ignoreUnknownMessages).To(BeTrue())

			dropCfg := newDropSlotConfig(nil, WithWait(false))
			Expect(dropCfg.wait).To(BeFalse())
		})

		It("NoopHandler methods all return nil", func() {
			var h NoopHandler
			Expect(h.HandleBegin(ctx, &BeginOperation{})).To(Succeed())
			Expect(h.HandleCommit(ctx, &CommitOperation{})).To(Succeed())
			Expect(h.HandleInsert(ctx, &InsertOperation{})).To(Succeed())
			Expect(h.HandleUpdate(ctx, &UpdateOperation{})).To(Succeed())
			Expect(h.HandleDelete(ctx, &DeleteOperation{})).To(Succeed())
			Expect(h.HandleTruncate(ctx, &TruncateOperation{})).To(Succeed())
		})
	})

	Describe("Connector", func() {
		ctx := context.Background()

		It("validates nil receiver/connection and empty args", func() {
			var nilConn *Connector
			Expect(nilConn.Start(ctx, "s", "p")).To(HaveOccurred())
			Expect(nilConn.Status(ctx)).To(HaveOccurred())
			_, err := nilConn.Receive(ctx)
			Expect(err).To(HaveOccurred())
			Expect(func() { nilConn.Ack(10) }).NotTo(Panic())

			c := &Connector{conn: &pgconn.PgConn{}}
			Expect(c.Start(ctx, "", "p")).To(MatchError(ContainSubstring("slot name is empty")))
			Expect(c.Start(ctx, "s", "")).To(MatchError(ContainSubstring("publication name is empty")))
		})

		It("advances Ack position monotonically", func() {
			c := &Connector{}
			c.Ack(100)
			Expect(c.position).To(Equal(pglogrepl.LSN(100)))
			c.Ack(50)
			Expect(c.position).To(Equal(pglogrepl.LSN(100)))
			c.Ack(250)
			Expect(c.position).To(Equal(pglogrepl.LSN(250)))
		})

		It("sanitizes and escapes publication names for plugin args", func() {
			Expect(publicationArg("my_pub")).To(Equal(`publication_names '"my_pub"'`))
			Expect(publicationArg(`bad'pub"name`)).To(Equal(`publication_names '"bad''pub""name"'`))
		})
	})

	Describe("Collector and Row", func() {
		var (
			h *spyHandler
			c *Collector
		)

		BeforeEach(func() {
			h = &spyHandler{}
			c = &Collector{
				handler:   h,
				relations: map[uint32]*pglogrepl.RelationMessage{},
				registry:  pgtype.NewMap(),
			}

			rel := encodeRelation(1001, "public", "users", []pglogrepl.RelationMessageColumn{
				{Flags: 1, Name: "id", DataType: pgtype.Int4OID, TypeModifier: -1},
				{Flags: 0, Name: "bio", DataType: pgtype.TextOID, TypeModifier: -1},
			})
			Expect(c.Collect(context.Background(), rel)).To(Succeed())
		})

		It("guards nil collector and nil handler", func() {
			var nilCol *Collector
			Expect(nilCol.Collect(context.Background(), nil)).To(MatchError(ContainSubstring("collector is nil")))

			noHandler := &Collector{}
			Expect(noHandler.Collect(context.Background(), nil)).To(MatchError(ContainSubstring("handler is nil")))
		})

		It("dispatches Begin, Insert, Update, Delete, Truncate, and Commit", func() {
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Microsecond)

			Expect(c.Collect(ctx, encodeBegin(10, now, 7))).To(Succeed())
			Expect(c.Collect(ctx, encodeInsert(1001, []pglogrepl.TupleDataColumn{
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("alice")},
			}))).To(Succeed())
			Expect(c.Collect(ctx, encodeUpdate(1001,
				[]pglogrepl.TupleDataColumn{
					{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
					{DataType: pglogrepl.TupleDataTypeText, Data: []byte("alice")},
				},
				[]pglogrepl.TupleDataColumn{
					{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
					{DataType: pglogrepl.TupleDataTypeNull},
				},
			))).To(Succeed())
			Expect(c.Collect(ctx, encodeDelete(1001, []pglogrepl.TupleDataColumn{
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
				{DataType: pglogrepl.TupleDataTypeNull},
			}))).To(Succeed())
			Expect(c.Collect(ctx, encodeTruncate(pglogrepl.TruncateOptionCascade|pglogrepl.TruncateOptionRestartIdentity, 1001))).To(Succeed())
			Expect(c.Collect(ctx, encodeCommit(10, 20, now))).To(Succeed())

			Expect(h.begins).To(HaveLen(1))
			Expect(h.begins[0].XID).To(Equal(uint32(7)))

			Expect(h.inserts).To(HaveLen(1))
			Expect(h.inserts[0].TableName).To(Equal(pgx.Identifier{"public", "users"}))
			var id int32
			var bio *string
			Expect(h.inserts[0].NewRow.Scan(&id, &bio)).To(Succeed())
			Expect(id).To(Equal(int32(42)))
			Expect(bio).NotTo(BeNil())
			Expect(*bio).To(Equal("alice"))

			Expect(h.updates).To(HaveLen(1))
			Expect(h.updates[0].NewRow.Scan(&id, &bio)).To(Succeed())
			Expect(bio).To(BeNil())

			Expect(h.deletes).To(HaveLen(1))
			Expect(h.truncates).To(HaveLen(1))
			Expect(h.truncates[0].Cascade).To(BeTrue())
			Expect(h.truncates[0].RestartIdentity).To(BeTrue())
			Expect(h.truncates[0].TableNames).To(Equal([]pgx.Identifier{{"public", "users"}}))

			Expect(h.commits).To(HaveLen(1))
			Expect(h.commits[0].TransactionEndLSN).To(Equal(pglogrepl.LSN(20)))
		})

		It("returns ErrUnchangedToast instead of silently decoding unchanged TOASTed columns as NULL", func() {
			Expect(c.Collect(context.Background(), encodeUpdate(1001, nil, []pglogrepl.TupleDataColumn{
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("42")},
				{DataType: pglogrepl.TupleDataTypeToast},
			}))).To(Succeed())

			Expect(h.updates).To(HaveLen(1))
			row, ok := h.updates[0].NewRow.(*Row)
			Expect(ok).To(BeTrue())
			Expect(row.IsUnchangedToast(0)).To(BeFalse())
			Expect(row.IsUnchangedToast(1)).To(BeTrue())

			var id int32
			var bio *string
			err := row.Scan(&id, &bio)
			Expect(err).To(MatchError(ErrUnchangedToast))

			_, err = row.Values()
			Expect(err).To(MatchError(ErrUnchangedToast))
		})

		It("returns an error when relation ID is unknown", func() {
			err := c.Collect(context.Background(), encodeInsert(9999, []pglogrepl.TupleDataColumn{
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("1")},
			}))
			Expect(err).To(MatchError(ContainSubstring("relation 9999 not found")))
		})

		It("handles FieldDescriptions bounds safely when tuple has more columns than relation", func() {
			row := &Row{
				metadata: &pglogrepl.TupleData{
					ColumnNum: 2,
					Columns: []*pglogrepl.TupleDataColumn{
						{DataType: pglogrepl.TupleDataTypeText, Data: []byte("1")},
						{DataType: pglogrepl.TupleDataTypeBinary, Data: []byte{0, 1}},
					},
				},
				relation: &pglogrepl.RelationMessage{
					RelationID: 1,
					Columns: []*pglogrepl.RelationMessageColumn{
						{Name: "id", DataType: pgtype.Int4OID, TypeModifier: -1},
					},
				},
				registry: pgtype.NewMap(),
			}
			fields := row.FieldDescriptions()
			Expect(fields).To(HaveLen(1))
			Expect(fields[0].Name).To(Equal("id"))
		})

		It("handles nil Row receivers safely", func() {
			var nilRow *Row
			Expect(nilRow.IsUnchangedToast(0)).To(BeFalse())
			Expect(nilRow.RawValues()).To(BeNil())
			Expect(nilRow.FieldDescriptions()).To(BeNil())
			_, err := nilRow.Values()
			Expect(err).To(HaveOccurred())
			Expect(nilRow.Scan()).To(HaveOccurred())
		})
	})

	Describe("manage helpers validation", func() {
		ctx := context.Background()

		It("rejects nil connection or empty names", func() {
			Expect(CreateSlot(ctx, nil, "s")).To(MatchError(ContainSubstring("connection is nil")))
			Expect(CreateSlot(ctx, &pgconn.PgConn{}, "")).To(MatchError(ContainSubstring("slot name is empty")))

			Expect(DropSlot(ctx, nil, "s")).To(MatchError(ContainSubstring("connection is nil")))
			Expect(DropSlot(ctx, &pgconn.PgConn{}, "")).To(MatchError(ContainSubstring("slot name is empty")))

			Expect(CreatePublication(ctx, nil, "p", nil)).To(MatchError(ContainSubstring("connection is nil")))
			Expect(CreatePublication(ctx, &pgconn.PgConn{}, "", nil)).To(MatchError(ContainSubstring("publication name is empty")))

			Expect(DropPublication(ctx, nil, "p")).To(MatchError(ContainSubstring("connection is nil")))
			Expect(DropPublication(ctx, &pgconn.PgConn{}, "")).To(MatchError(ContainSubstring("publication name is empty")))
		})
	})
})
