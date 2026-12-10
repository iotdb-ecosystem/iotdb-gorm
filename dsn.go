package iotdb

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPort       = "18080"
	defaultTimeout    = 15 * time.Second
	defaultRowLimit   = 1000
	maxSQLLength      = 1 << 20
	maxResponseLength = 64 << 20
)

// TimestampPrecision controls how numeric TIMESTAMP values from REST are decoded.
type TimestampPrecision string

const (
	PrecisionMilliseconds TimestampPrecision = "ms"
	PrecisionMicroseconds TimestampPrecision = "us"
	PrecisionNanoseconds  TimestampPrecision = "ns"
)

type SQLModel string

const (
	TreeModel  SQLModel = "tree"
	TableModel SQLModel = "table"
)

// Config is the parsed configuration for an IoTDB Table REST v1 connection.
type Config struct {
	Model              SQLModel
	BaseURL            *url.URL
	Database           string
	Username           string
	Password           string
	Timeout            time.Duration
	RowLimit           int
	TimestampPrecision TimestampPrecision
	Location           *time.Location
}

// ParseDSN parses iotdb:// or iotdbs:// DSNs. The database is the first URL
// path segment; credentials must be URL-escaped when they contain reserved
// characters.
func ParseDSN(dsn string) (Config, error) {
	parsed, err := url.Parse(dsn)
	if err != nil {
		return Config{}, fmt.Errorf("invalid IoTDB DSN URL")
	}
	rawQuery := parsed.RawQuery

	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "iotdb", "http":
		parsed.Scheme = "http"
	case "iotdbs", "https":
		parsed.Scheme = "https"
	default:
		return Config{}, fmt.Errorf("IoTDB DSN scheme must be iotdb, iotdbs, http, or https")
	}

	if parsed.User == nil || parsed.User.Username() == "" {
		return Config{}, fmt.Errorf("IoTDB DSN must include username and password")
	}
	password, hasPassword := parsed.User.Password()
	if !hasPassword {
		return Config{}, fmt.Errorf("IoTDB DSN must include username and password")
	}

	host, port, err := normalizeAddress(parsed.Hostname(), parsed.Port())
	if err != nil {
		return Config{}, err
	}
	parsed.Host = net.JoinHostPort(host, port)
	username := parsed.User.Username()
	parsed.User = nil

	database, err := url.PathUnescape(strings.TrimPrefix(parsed.EscapedPath(), "/"))
	if err != nil || strings.Contains(database, "/") {
		return Config{}, fmt.Errorf("invalid IoTDB database in DSN path")
	}
	parsed.Path = ""
	parsed.RawPath = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""

	config := Config{
		Model:              TableModel,
		BaseURL:            parsed,
		Database:           database,
		Username:           username,
		Password:           password,
		Timeout:            defaultTimeout,
		RowLimit:           defaultRowLimit,
		TimestampPrecision: PrecisionMilliseconds,
		Location:           time.UTC,
	}
	parameters, err := url.ParseQuery(rawQuery)
	if err != nil {
		return Config{}, fmt.Errorf("invalid IoTDB DSN query parameters")
	}
	for key, values := range parameters {
		if len(values) != 1 {
			return Config{}, fmt.Errorf("IoTDB DSN parameter %q must appear once", key)
		}
		value := values[0]
		switch key {
		case "model":
			model := SQLModel(strings.ToLower(value))
			if model != TreeModel && model != TableModel {
				return Config{}, fmt.Errorf("IoTDB DSN model must be tree or table")
			}
			config.Model = model
		case "timeout":
			timeout, parseErr := time.ParseDuration(value)
			if parseErr != nil || timeout <= 0 {
				return Config{}, fmt.Errorf("invalid IoTDB DSN timeout")
			}
			config.Timeout = timeout
		case "row_limit":
			limit, parseErr := strconv.Atoi(value)
			if parseErr != nil || limit <= 0 {
				return Config{}, fmt.Errorf("invalid IoTDB DSN row_limit")
			}
			config.RowLimit = limit
		case "precision":
			precision := TimestampPrecision(value)
			if precision != PrecisionMilliseconds && precision != PrecisionMicroseconds && precision != PrecisionNanoseconds {
				return Config{}, fmt.Errorf("IoTDB DSN precision must be ms, us, or ns")
			}
			config.TimestampPrecision = precision
		case "loc":
			location, parseErr := time.LoadLocation(value)
			if parseErr != nil {
				return Config{}, fmt.Errorf("invalid IoTDB DSN loc")
			}
			config.Location = location
		default:
			return Config{}, fmt.Errorf("unknown IoTDB DSN parameter %q", key)
		}
	}
	if config.Model == TreeModel && config.Database != "" {
		return Config{}, fmt.Errorf("Tree-model DSNs must not include a database path")
	}

	return config, nil
}

func normalizeAddress(host, port string) (string, string, error) {
	if host == "" {
		return "", "", fmt.Errorf("IoTDB DSN host is required")
	}
	if port == "" {
		port = defaultPort
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", "", fmt.Errorf("invalid IoTDB REST port")
	}
	return host, strconv.Itoa(portNumber), nil
}
