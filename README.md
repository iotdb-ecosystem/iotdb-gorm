# GORM REST Adapter

A standalone Go SQL driver and GORM dialector for time-series data over the REST API. It supports both hierarchical paths and relational tables without changing the upstream dialector.

## Install

```sh
go get github.com/iotdbeco/iotdb-gorm
```

## Configure

Use a DSN with escaped credentials. Select the relational model with a database path, or the hierarchical model with `?model=tree` and no database path.

```text
iotdb://user:password@host:18080/telemetry
iotdb://user:password@host:18080/?model=tree
```

Open the dialector and provide a model-specific schema. For relational tables, mark the timestamp with `iotdb:"time"`, and optional identifiers with `iotdb:"tag"` or `iotdb:"attribute"`; unmarked values are fields.

```go
type Reading struct {
    Time        time.Time `gorm:"column:time;primaryKey" iotdb:"time"`
    Device      string    `gorm:"primaryKey" iotdb:"tag"`
    Temperature float64   `iotdb:"field"`
}

func (Reading) TableName() string { return "readings" }

db, err := gorm.Open(iotdb.Open(os.Getenv("IOTDB_DSN")), &gorm.Config{})
```

Table migrations create missing tables and do not alter existing schemas. Hierarchical schema changes use explicit SQL. REST transactions, generated IDs, and affected-row counts are unavailable.

## Test

```sh
go test ./...
```

The standalone package does not require a native client library. An optional remote smoke test runs when `IOTDB_TEST_DSN` is set.

## Provenance

This project is the Apache IoTDB counterpart of [`thinkgos/tdengine-gorm`](https://github.com/thinkgos/tdengine-gorm), a TDengine ORM provider integration. Upstream is licensed under MIT; any upstream code adapted for IoTDB remains under that license. Attribution is recorded in [NOTICE](NOTICE).
