# pgxcdc

[![CI](https://github.com/pgx-contrib/pgxcdc/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxcdc/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxcdc)](https://github.com/pgx-contrib/pgxcdc/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxcdc.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxcdc)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxcdc)](LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![pgx Version](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)

Logical replication consumer for [pgx v5](https://github.com/jackc/pgx).

## Features

- Typed `Insert`, `Update`, `Delete`, and `Truncate` events with `BEGIN` / `COMMIT` framing
- Replicated rows expose `pgx.CollectableRow` — decode with `pgx.RowTo` / `pgx.RowToStructByName`
- Slot and publication helpers (`CreateSlot`, `DropSlot`, `CreatePublication`, `DropPublication`)
- At-least-once delivery — the slot advances only after `HandleCommit` returns nil, so failed transactions replay on restart

## Installation

```bash
go get github.com/pgx-contrib/pgxcdc
```

Your Postgres server must be configured with `wal_level=logical`.

## Usage

```go
package main

import (
    "context"
    "os"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgconn"
    "github.com/pgx-contrib/pgxcdc"
)

type Logger struct {
    pgxcdc.NoopHandler
}

func (Logger) HandleInsert(ctx context.Context, op *pgxcdc.InsertOperation) error {
    var id int
    var name string
    if err := op.NewRow.Scan(&id, &name); err != nil {
        return err
    }
    // ... forward to your sink
    return nil
}

func main() {
    ctx := context.Background()
    dsn := os.Getenv("PGX_DATABASE_URL")

    // 1. Create a publication on a normal connection.
    normal, err := pgconn.Connect(ctx, dsn)
    must(err)
    must(pgxcdc.CreatePublication(ctx, normal, "users_pub", []pgx.Identifier{{"public", "users"}}))
    must(normal.Close(ctx))

    // 2. Create a slot on a replication connection.
    cfg, err := pgconn.ParseConfig(dsn)
    must(err)
    cfg.RuntimeParams["replication"] = "database"
    repl, err := pgconn.ConnectConfig(ctx, cfg)
    must(err)
    must(pgxcdc.CreateSlot(ctx, repl, "users_slot"))

    // 3. Run the broker.
    broker := pgxcdc.NewBroker(
        repl,
        Logger{},
        pgxcdc.WithSlot("users_slot"),
        pgxcdc.WithPublication("users_pub"),
    )
    must(broker.Run(ctx))
}

func must(err error) { if err != nil { panic(err) } }
```

## Non-goals

pgxcdc deliberately stays narrow. The following pgoutput features are not handled, and there are no plans to add them:

- Streaming in-progress transactions (`StreamStart` / `StreamStop` / `StreamCommit` / `StreamAbort`)
- `Origin`, `Type`, and `LogicalDecodingMessage` events
- Physical replication

If you need any of these, drive [pglogrepl](https://github.com/jackc/pglogrepl) directly.

## Development

### DevContainer

Open in VS Code with the Dev Containers extension. The environment provides Go,
Nix, and a PostgreSQL 18 instance started with `wal_level=logical`.

```
PGX_DATABASE_URL=postgres://vscode@postgres:5432/pgxcdc?sslmode=disable
```

### Nix

```bash
nix develop          # enter shell with Go
go tool ginkgo run -r
```

### Run tests

```bash
# Unit tests only (no database required — integration specs skip)
go tool ginkgo run -r

# With integration tests
export PGX_DATABASE_URL="postgres://localhost/pgxcdc?sslmode=disable"
go tool ginkgo run -r
```

## License

[MIT](LICENSE)
