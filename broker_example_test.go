package pgxrepl_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pgx-contrib/pgxrepl"
)

type insertPrinter struct {
	pgxrepl.NoopHandler
}

func (insertPrinter) HandleInsert(_ context.Context, op *pgxrepl.InsertOperation) error {
	var id int
	var name string
	if err := op.NewRow.Scan(&id, &name); err != nil {
		return err
	}
	fmt.Printf("insert %s: id=%d name=%s\n", op.TableName.Sanitize(), id, name)
	return nil
}

func ExampleNewBroker() {
	dsn := os.Getenv("PGX_DATABASE_URL")
	if dsn == "" {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	normal, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		panic(err)
	}
	defer normal.Close(ctx)

	if err := pgxrepl.CreatePublication(ctx, normal, "users_pub", []pgx.Identifier{{"public", "users"}}); err != nil {
		panic(err)
	}

	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		panic(err)
	}
	cfg.RuntimeParams["replication"] = "database"

	repl, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		panic(err)
	}
	defer repl.Close(ctx)

	if err := pgxrepl.CreateSlot(ctx, repl, "users_slot"); err != nil {
		panic(err)
	}

	broker := pgxrepl.NewBroker(
		repl,
		insertPrinter{},
		pgxrepl.WithSlot("users_slot"),
		pgxrepl.WithPublication("users_pub"),
		pgxrepl.WithStatusInterval(10*time.Second),
	)
	if err := broker.Run(ctx); err != nil {
		panic(err)
	}
}
