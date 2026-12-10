package iotdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

const DefaultDriverName = "iotdbTableRest"

type Driver struct{}

type connector struct {
	driver *Driver
	config Config
	client *http.Client
}

func init() {
	sql.Register(DefaultDriverName, &Driver{})
}

func (d *Driver) Open(dsn string) (driver.Conn, error) {
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return c.Connect(context.Background())
}

func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	config, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 10,
		MaxConnsPerHost:     100,
		IdleConnTimeout:     90 * time.Second,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	}
	return &connector{
		driver: d,
		config: config,
		client: &http.Client{Transport: transport, Timeout: config.Timeout},
	}, nil
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &Conn{config: c.config, client: c.client}, nil
}

func (c *connector) Driver() driver.Driver {
	return c.driver
}

var (
	_ driver.Driver        = (*Driver)(nil)
	_ driver.DriverContext = (*Driver)(nil)
	_ driver.Connector     = (*connector)(nil)
)

type Conn struct {
	config Config
	client *http.Client

	mu     sync.Mutex
	closed bool
}

func (c *Conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *Conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if len(query) > maxSQLLength {
		return nil, fmt.Errorf("IoTDB SQL statement exceeds %d bytes", maxSQLLength)
	}
	return &statement{conn: c, query: query, numInput: len(parameterOffsets(query))}, nil
}

func (c *Conn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()
	c.client.CloseIdleConnections()
	return nil
}

func (c *Conn) Begin() (driver.Tx, error) {
	return nil, ErrTransactionsNotSupported
}

func (c *Conn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return nil, ErrTransactionsNotSupported
}

func (c *Conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sqlText, err := interpolateParams(query, args, c.config)
	if err != nil {
		return nil, err
	}
	var response responseEnvelope
	var payload any = nonQueryRequest{SQL: sqlText, Database: c.config.Database}
	if c.config.Model == TreeModel {
		payload = treeSQLRequest{SQL: sqlText}
	}
	if _, err := c.postJSON(ctx, c.nonQueryEndpoint(), payload, &response, true); err != nil {
		return nil, err
	}
	return Result{Code: response.Code, Message: response.Message}, nil
}

func (c *Conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.config.Model == TableModel && c.config.Database == "" {
		return nil, fmt.Errorf("IoTDB Table REST queries require a database in the DSN")
	}
	sqlText, err := interpolateParams(query, args, c.config)
	if err != nil {
		return nil, err
	}
	var response queryResponse
	var payload any = queryRequest{Database: c.config.Database, SQL: sqlText, RowLimit: c.config.RowLimit}
	if c.config.Model == TreeModel {
		payload = treeSQLRequest{SQL: sqlText}
	}
	if _, err := c.postJSON(ctx, c.queryEndpoint(), payload, &response, false); err != nil {
		return nil, err
	}
	if c.config.Model == TreeModel {
		response.normalizeTreeColumnNames()
	}
	return newRows(&response, c.config)
}

func (c *Conn) Ping(ctx context.Context) error {
	return c.ping(ctx)
}

func (c *Conn) IsValid() bool {
	return c.checkOpen() == nil
}

func (c *Conn) ResetSession(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.checkOpen()
}

func (c *Conn) checkOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return driver.ErrBadConn
	}
	return nil
}

var (
	_ driver.Conn               = (*Conn)(nil)
	_ driver.ConnBeginTx        = (*Conn)(nil)
	_ driver.ExecerContext      = (*Conn)(nil)
	_ driver.QueryerContext     = (*Conn)(nil)
	_ driver.Pinger             = (*Conn)(nil)
	_ driver.SessionResetter    = (*Conn)(nil)
	_ driver.Validator          = (*Conn)(nil)
	_ driver.ConnPrepareContext = (*Conn)(nil)
)
