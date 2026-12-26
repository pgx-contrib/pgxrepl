package pgxcdc

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func encodeXLogData(walStart, serverWALEnd uint64, walData []byte) []byte {
	var b []byte
	b = append(b, pglogrepl.XLogDataByteID)
	b = binary.BigEndian.AppendUint64(b, walStart)
	b = binary.BigEndian.AppendUint64(b, serverWALEnd)
	b = binary.BigEndian.AppendUint64(b, 0) // server time
	b = append(b, walData...)
	return b
}

func encodePrimaryKeepalive(serverWALEnd uint64, replyRequested bool) []byte {
	var b []byte
	b = append(b, pglogrepl.PrimaryKeepaliveMessageByteID)
	b = binary.BigEndian.AppendUint64(b, serverWALEnd)
	b = binary.BigEndian.AppendUint64(b, 0)
	if replyRequested {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	return b
}

type fakePGServer struct {
	ln           net.Listener
	mu           sync.Mutex
	queries      []string
	statusUpdate []byte
	sendErr      bool
	wg           sync.WaitGroup
}

func startFakePG(frames [][]byte, sendErr bool) *fakePGServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	s := &fakePGServer{ln: ln, sendErr: sendErr}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer c.Close()
				s.serve(c, frames)
			}(conn)
		}
	}()
	return s
}

func (s *fakePGServer) close() {
	_ = s.ln.Close()
	s.wg.Wait()
}

func (s *fakePGServer) dsn() string {
	return fmt.Sprintf("postgres://test@%s/test?sslmode=disable", s.ln.Addr().String())
}

func (s *fakePGServer) serve(conn net.Conn, frames [][]byte) {
	backend := pgproto3.NewBackend(conn, conn)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}

	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := backend.Flush(); err != nil {
		return
	}

	for {
		msg, err := backend.Receive()
		if err != nil {
			return
		}

		switch m := msg.(type) {
		case *pgproto3.Terminate:
			return
		case *pgproto3.Query:
			s.mu.Lock()
			s.queries = append(s.queries, m.String)
			s.mu.Unlock()

			upper := strings.ToUpper(m.String)
			switch {
			case strings.HasPrefix(upper, "CREATE_REPLICATION_SLOT"):
				backend.Send(&pgproto3.RowDescription{
					Fields: []pgproto3.FieldDescription{
						{Name: []byte("slot_name"), DataTypeOID: pgtype.TextOID, Format: pgtype.TextFormatCode},
						{Name: []byte("consistent_point"), DataTypeOID: pgtype.TextOID, Format: pgtype.TextFormatCode},
						{Name: []byte("snapshot_name"), DataTypeOID: pgtype.TextOID, Format: pgtype.TextFormatCode},
						{Name: []byte("output_plugin"), DataTypeOID: pgtype.TextOID, Format: pgtype.TextFormatCode},
					},
				})
				backend.Send(&pgproto3.DataRow{
					Values: [][]byte{[]byte("test_slot"), []byte("0/100"), []byte("snap1"), []byte("pgoutput")},
				})
				backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("CREATE_REPLICATION_SLOT")})
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				_ = backend.Flush()

			case strings.HasPrefix(upper, "START_REPLICATION"):
				backend.Send(&pgproto3.CopyBothResponse{})
				if s.sendErr {
					backend.Send(&pgproto3.ErrorResponse{
						Severity: "FATAL",
						Code:     "55006",
						Message:  "replication slot is active",
					})
					_ = backend.Flush()
					return
				}
				for _, f := range frames {
					backend.Send(&pgproto3.CopyData{Data: f})
				}
				if err := backend.Flush(); err != nil {
					return
				}

				for {
					cmsg, err := backend.Receive()
					if err != nil {
						return
					}
					if cd, ok := cmsg.(*pgproto3.CopyData); ok && len(cd.Data) > 0 && cd.Data[0] == 'r' {
						s.mu.Lock()
						s.statusUpdate = append([]byte(nil), cd.Data...)
						s.mu.Unlock()
					}
				}

			default:
				backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("OK")})
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				_ = backend.Flush()
			}
		}
	}
}

type failCommitHandler struct {
	NoopHandler
	err error
}

func (f failCommitHandler) HandleCommit(context.Context, *CommitOperation) error {
	return f.err
}

var _ = Describe("Wire-protocol unit tests", func() {
	It("executes CreateSlot, DropSlot, CreatePublication, and DropPublication against fake Postgres", func() {
		srv := startFakePG(nil, false)
		defer srv.close()

		ctx := context.Background()
		conn, err := pgconn.Connect(ctx, srv.dsn())
		Expect(err).NotTo(HaveOccurred())
		defer conn.Close(ctx)

		Expect(CreateSlot(ctx, conn, "s1")).To(Succeed())
		Expect(DropSlot(ctx, conn, "s1", WithWait(false))).To(Succeed())
		Expect(CreatePublication(ctx, conn, "p_all", nil)).To(Succeed())
		Expect(CreatePublication(ctx, conn, "p_tbl", []pgx.Identifier{{"public", "users"}})).To(Succeed())
		Expect(DropPublication(ctx, conn, "p_all")).To(Succeed())
	})

	It("streams WAL frames through Broker.Run, acks commit LSN, and handles keepalives", func() {
		now := time.Now().UTC().Truncate(time.Microsecond)
		rel := encodeRelation(1001, "public", "users", []pglogrepl.RelationMessageColumn{
			{Flags: 1, Name: "id", DataType: pgtype.Int4OID, TypeModifier: -1},
			{Flags: 0, Name: "name", DataType: pgtype.TextOID, TypeModifier: -1},
		})
		frames := [][]byte{
			{}, // empty CopyData should be ignored safely
			encodePrimaryKeepalive(0x200, true),
			encodeXLogData(0x100, 0x200, rel),
			encodeXLogData(0x110, 0x200, encodeBegin(0x150, now, 1)),
			encodeXLogData(0x120, 0x200, encodeInsert(1001, []pglogrepl.TupleDataColumn{
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("7")},
				{DataType: pglogrepl.TupleDataTypeText, Data: []byte("bob")},
			})),
			encodeXLogData(0x130, 0x200, encodeCommit(0x150, 0x160, now)),
			encodePrimaryKeepalive(0x200, true),
		}

		srv := startFakePG(frames, false)
		defer srv.close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		conn, err := pgconn.Connect(ctx, srv.dsn())
		Expect(err).NotTo(HaveOccurred())
		defer conn.Close(context.Background())

		h := &spyHandler{}
		done := make(chan error, 1)
		broker := NewBroker(
			conn,
			h,
			WithSlot("s1"),
			WithPublication("p1"),
			WithStatusInterval(50*time.Millisecond),
			WithLogger(slog.Default()),
		)

		go func() {
			done <- broker.Run(ctx)
		}()

		Eventually(func() bool {
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if len(srv.statusUpdate) < 25 {
				return false
			}
			// StandbyStatusUpdate layout: 'r' (1) + write(8) + flush(8) + apply(8)
			flushLSN := binary.BigEndian.Uint64(srv.statusUpdate[9:17])
			applyLSN := binary.BigEndian.Uint64(srv.statusUpdate[17:25])
			return flushLSN == 0x160 && applyLSN == 0x160
		}, "2s", "10ms").Should(BeTrue())

		cancel()
		Expect(<-done).To(MatchError(context.Canceled))
		Expect(h.begins).To(HaveLen(1))
		Expect(h.inserts).To(HaveLen(1))
		Expect(h.commits).To(HaveLen(1))
	})

	It("returns PgError when backend sends ErrorResponse during streaming", func() {
		srv := startFakePG(nil, true)
		defer srv.close()

		ctx := context.Background()
		conn, err := pgconn.Connect(ctx, srv.dsn())
		Expect(err).NotTo(HaveOccurred())
		defer conn.Close(ctx)

		broker := NewBroker(conn, NoopHandler{}, WithSlot("s1"), WithPublication("p1"))
		err = broker.Run(ctx)
		var pgErr *pgconn.PgError
		Expect(errors.As(err, &pgErr)).To(BeTrue())
		Expect(pgErr.Code).To(Equal("55006"))
	})

	It("propagates HandleCommit error without advancing LSN", func() {
		boom := errors.New("commit failed")
		conn := &Connector{}
		ack := &ackingHandler{
			Handler:   failCommitHandler{err: boom},
			connector: conn,
		}

		err := ack.HandleCommit(context.Background(), &CommitOperation{TransactionEndLSN: 0x999})
		Expect(err).To(MatchError(boom))
		Expect(conn.position).To(Equal(pglogrepl.LSN(0)))
	})

	It("handles unknown pgoutput messages according to ignoreUnknownMessages", func() {
		// LogicalDecodingMessage ('M') is not handled by Collector.
		var msg []byte
		msg = append(msg, 'M')
		msg = append(msg, 0) // flags
		msg = binary.BigEndian.AppendUint64(msg, 0x100)
		msg = append(msg, "prefix"...)
		msg = append(msg, 0)
		msg = binary.BigEndian.AppendUint32(msg, 2)
		msg = append(msg, "hi"...)

		c := &Collector{handler: NoopHandler{}}
		Expect(c.Collect(context.Background(), msg)).To(MatchError(ContainSubstring("unsupported pgoutput message")))

		c.ignoreUnknownMessages = true
		Expect(c.Collect(context.Background(), msg)).To(Succeed())
	})
})
