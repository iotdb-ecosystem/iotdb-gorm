package iotdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseDSN(t *testing.T) {
	tests := []struct {
		name     string
		dsn      string
		wantURL  string
		wantDB   string
		wantUser string
	}{
		{
			name:     "escaped credentials and options",
			dsn:      "iotdb://sensor:p%40ss@localhost:18080/telemetry?row_limit=250&timeout=3s&precision=us&loc=Asia%2FShanghai",
			wantURL:  "http://localhost:18080",
			wantDB:   "telemetry",
			wantUser: "sensor",
		},
		{
			name:     "TLS and no database for setup statements",
			dsn:      "iotdbs://root:root@localhost:18443/",
			wantURL:  "https://localhost:18443",
			wantUser: "root",
		},
		{
			name:     "default REST port",
			dsn:      "http://root:root@localhost/telemetry",
			wantURL:  "http://localhost:18080",
			wantDB:   "telemetry",
			wantUser: "root",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config, err := ParseDSN(test.dsn)
			if err != nil {
				t.Fatal(err)
			}
			if config.BaseURL.String() != test.wantURL || config.Database != test.wantDB || config.Username != test.wantUser {
				t.Fatalf("parsed DSN = %q, %q, %q", config.BaseURL, config.Database, config.Username)
			}
			if test.name == "escaped credentials and options" {
				if config.Password != "p@ss" || config.RowLimit != 250 || config.Timeout != 3*time.Second || config.TimestampPrecision != PrecisionMicroseconds {
					t.Fatalf("parsed options = %+v", config)
				}
				if config.Location.String() != "Asia/Shanghai" {
					t.Fatalf("location = %q", config.Location)
				}
			}
		})
	}
}

func TestParseDSNRejectsInvalidSettings(t *testing.T) {
	for _, dsn := range []string{
		"iotdb://user@localhost/db",
		"iotdb://user:pass@localhost:0/db",
		"iotdb://user:pass@localhost/db?row_limit=0",
		"iotdb://user:pass@localhost/db?precision=seconds",
		"iotdb://user:pass@localhost/db?unexpected=yes",
		"iotdb://user:pass@localhost/db/extra",
		"tcp://user:pass@localhost/db",
	} {
		if _, err := ParseDSN(dsn); err == nil {
			t.Errorf("ParseDSN(%q) succeeded unexpectedly", dsn)
		}
	}
}

func TestTableRESTQueryExecAndPing(t *testing.T) {
	var queryBody queryRequest
	var nonQueryBody nonQueryRequest
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == pingEndpoint {
			if _, _, ok := request.BasicAuth(); ok {
				t.Error("ping should not send credentials")
			}
			writer.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(writer, `{"code":200,"message":"SUCCESS_STATUS"}`)
			return
		}
		username, password, ok := request.BasicAuth()
		if !ok || username != "sensor" || password != "p@ss" {
			t.Errorf("unexpected authentication: %q", request.Header.Get("Authorization"))
			writer.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(writer, `{"code":801,"message":"WRONG_LOGIN_PASSWORD"}`)
			return
		}
		if request.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type = %q", request.Header.Get("Content-Type"))
		}
		defer request.Body.Close()
		switch request.URL.Path {
		case tableQueryEndpoint:
			if err := jsonNewDecoder(request.Body, &queryBody); err != nil {
				t.Errorf("decode query request: %v", err)
			}
			writer.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(writer, `{"column_names":["temperature","active","time"],"data_types":["FLOAT","BOOLEAN","TIMESTAMP"],"values":[[21.5,true,1739702535000],[null,false,"2025-02-16T07:02:16Z"]]}`)
		case tableNonQueryEndpoint:
			if err := jsonNewDecoder(request.Body, &nonQueryBody); err != nil {
				t.Errorf("decode non-query request: %v", err)
			}
			writer.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(writer, `{"code":200,"message":"SUCCESS_STATUS"}`)
		default:
			t.Errorf("unexpected request path: %s", request.URL.Path)
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	db, err := openTestDB(t, server.URL, "telemetry?row_limit=25&timeout=2s")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("PingContext: %v", err)
	}
	rows, err := db.QueryContext(context.Background(), "SELECT temperature, active, time FROM readings WHERE device_id = ?", "sensor'1")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	if queryBody.Database != "telemetry" || queryBody.RowLimit != 25 {
		t.Fatalf("query database/row limit = %q/%d", queryBody.Database, queryBody.RowLimit)
	}
	if queryBody.SQL != "SELECT temperature, active, time FROM readings WHERE device_id = 'sensor''1'" {
		t.Fatalf("query SQL = %q", queryBody.SQL)
	}
	if columns, err := rows.Columns(); err != nil || strings.Join(columns, ",") != "temperature,active,time" {
		t.Fatalf("Columns = %v, %v", columns, err)
	}
	columnTypes, err := rows.ColumnTypes()
	if err != nil || columnTypes[0].DatabaseTypeName() != "FLOAT" || columnTypes[1].ScanType().Kind() != reflect.Bool || columnTypes[2].ScanType().String() != "time.Time" {
		t.Fatalf("ColumnTypes = %v, %v", columnTypes, err)
	}
	if nullable, known := columnTypes[0].Nullable(); known || nullable {
		t.Fatalf("nullability = %v, known %v; want unknown", nullable, known)
	}
	if !rows.Next() {
		t.Fatalf("expected first row, got %v", rows.Err())
	}
	var temperature float64
	var active bool
	var timestamp time.Time
	if err := rows.Scan(&temperature, &active, &timestamp); err != nil {
		t.Fatal(err)
	}
	if temperature != 21.5 || !active || !timestamp.Equal(time.Date(2025, 2, 16, 10, 42, 15, 0, time.UTC)) {
		t.Fatalf("first row = %v, %v, %v", temperature, active, timestamp)
	}
	if !rows.Next() {
		t.Fatalf("expected second row, got %v", rows.Err())
	}
	var nullableTemperature sql.NullFloat64
	if err := rows.Scan(&nullableTemperature, &active, &timestamp); err != nil {
		t.Fatal(err)
	}
	if nullableTemperature.Valid || active || !timestamp.Equal(time.Date(2025, 2, 16, 7, 2, 16, 0, time.UTC)) {
		t.Fatalf("second row = %v, %v, %v", nullableTemperature, active, timestamp)
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected additional row or error: %v", rows.Err())
	}
	_ = rows.Close()

	result, err := db.ExecContext(context.Background(), "CREATE TABLE readings (time TIMESTAMP TIME, temperature FLOAT FIELD)")
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	if nonQueryBody.Database != "telemetry" || nonQueryBody.SQL != "CREATE TABLE readings (time TIMESTAMP TIME, temperature FLOAT FIELD)" {
		t.Fatalf("non-query body = %+v", nonQueryBody)
	}
	if result == nil {
		t.Fatal("expected a non-nil Exec result")
	}
	if _, err := result.RowsAffected(); !errors.Is(err, ErrRowsAffectedUnavailable) {
		t.Fatalf("RowsAffected error = %v", err)
	}
	if _, err := result.LastInsertId(); !errors.Is(err, ErrLastInsertIDUnavailable) {
		t.Fatalf("LastInsertId error = %v", err)
	}
}

func TestTreeRESTQueryAndExec(t *testing.T) {
	var queryPayload map[string]json.RawMessage
	var execPayload map[string]json.RawMessage
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type = %q", request.Header.Get("Content-Type"))
		}
		if username, password, ok := request.BasicAuth(); !ok || username != "sensor" || password != "p@ss" {
			t.Errorf("unexpected Basic auth for %s", request.URL.Path)
		}
		defer request.Body.Close()
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case treeQueryEndpoint:
			if err := json.NewDecoder(request.Body).Decode(&queryPayload); err != nil {
				t.Errorf("decode query request: %v", err)
			}
			_, _ = io.WriteString(writer, `{"code":200,"data":{"columnNames":["Time","root.site.pump.temperature"],"columnTypes":["TIMESTAMP","DOUBLE"],"values":[[1739702535000,21.5]]}}`)
		case treeNonQueryEndpoint:
			if err := json.NewDecoder(request.Body).Decode(&execPayload); err != nil {
				t.Errorf("decode non-query request: %v", err)
			}
			_, _ = io.WriteString(writer, `{"code":200,"message":"SUCCESS_STATUS"}`)
		default:
			t.Errorf("unexpected REST path: %s", request.URL.Path)
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	hostPort := strings.TrimPrefix(server.URL, "http://")
	connector, err := (&Driver{}).OpenConnector("iotdb://sensor:p%40ss@" + hostPort + "/?model=tree")
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT temperature FROM root.site.pump WHERE time >= ? LIMIT 10", int64(1739702535000))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	var querySQL string
	if err := json.Unmarshal(queryPayload["sql"], &querySQL); err != nil {
		t.Fatalf("decode tree query SQL: %v", err)
	}
	if len(queryPayload) != 1 || querySQL != "SELECT temperature FROM root.site.pump WHERE time >= 1739702535000 LIMIT 10" {
		t.Fatalf("tree query payload = %s", queryPayload)
	}
	if columns, err := rows.Columns(); err != nil || strings.Join(columns, ",") != "time,temperature" {
		t.Fatalf("Columns = %v, %v", columns, err)
	}
	if !rows.Next() {
		t.Fatalf("expected one row, got %v", rows.Err())
	}
	var timestamp time.Time
	var temperature float64
	if err := rows.Scan(&timestamp, &temperature); err != nil {
		t.Fatal(err)
	}
	if !timestamp.Equal(time.Date(2025, 2, 16, 10, 42, 15, 0, time.UTC)) || temperature != 21.5 {
		t.Fatalf("row = %v, %v", timestamp, temperature)
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected additional row or error: %v", rows.Err())
	}
	_ = rows.Close()

	if _, err := db.ExecContext(context.Background(), "INSERT INTO root.site.pump(timestamp, temperature) VALUES(1739702535000, 21.5)"); err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	var execSQL string
	if err := json.Unmarshal(execPayload["sql"], &execSQL); err != nil {
		t.Fatalf("decode tree non-query SQL: %v", err)
	}
	if len(execPayload) != 1 || execSQL != "INSERT INTO root.site.pump(timestamp, temperature) VALUES(1739702535000, 21.5)" {
		t.Fatalf("tree non-query payload = %s", execPayload)
	}
}

func TestRESTApplicationErrorAndTransactions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(writer, `{"code":411,"message":"RESULT_ROW_LIMIT_EXCEEDED"}`)
	}))
	defer server.Close()
	db, err := openTestDB(t, server.URL, "telemetry")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Query("SELECT * FROM readings")
	var restError *RESTError
	if !errors.As(err, &restError) || restError.Code != 411 || restError.Message != "RESULT_ROW_LIMIT_EXCEEDED" {
		t.Fatalf("query error = %#v", err)
	}
	if _, err := db.Begin(); !errors.Is(err, ErrTransactionsNotSupported) {
		t.Fatalf("Begin error = %v", err)
	}
}

func TestConnectionCloseReleasesAndRejects(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	config, err := ParseDSN("iotdb://user:password@" + strings.TrimPrefix(server.URL, "http://") + "/telemetry")
	if err != nil {
		t.Fatal(err)
	}
	connection, err := (&Driver{}).OpenConnector("iotdb://user:password@" + strings.TrimPrefix(server.URL, "http://") + "/telemetry")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := connection.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.(driver.QueryerContext).QueryContext(context.Background(), "SELECT * FROM readings", nil); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("query after close error = %v", err)
	}
	if config.Database != "telemetry" {
		t.Fatalf("parsed database = %q", config.Database)
	}
}

func TestParameterInterpolationAndLiterals(t *testing.T) {
	config, err := ParseDSN("iotdb://user:secret@localhost/telemetry")
	if err != nil {
		t.Fatal(err)
	}
	query := "SELECT '?' AS literal, value FROM readings WHERE value = ? /* ? */ -- ?\n"
	got, err := interpolateParams(query, []driver.NamedValue{{Ordinal: 1, Value: int64(7)}}, config)
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT '?' AS literal, value FROM readings WHERE value = 7 /* ? */ -- ?\n"
	if got != want {
		t.Fatalf("interpolated query = %q, want %q", got, want)
	}
	if _, err := interpolateParams("SELECT ?", nil, config); err == nil {
		t.Fatal("missing parameter should fail")
	}

	tests := []struct {
		value driver.Value
		want  string
	}{
		{value: "x' OR 1=1 --", want: "'x'' OR 1=1 --'"},
		{value: []byte{0, 0xff, 0x41}, want: "X'00ff41'"},
		{value: nil, want: "NULL"},
		{value: true, want: "true"},
		{value: time.Date(2025, 2, 16, 12, 0, 0, 123456000, time.FixedZone("plus-eight", 8*60*60)), want: "2025-02-16T04:00:00.123+00:00"},
	}
	for _, test := range tests {
		got, err := parameterLiteral(test.value, config)
		if err != nil || got != test.want {
			t.Errorf("parameterLiteral(%#v) = %q, %v; want %q", test.value, got, err, test.want)
		}
	}
	if _, err := parameterLiteral(math.NaN(), config); err == nil {
		t.Fatal("NaN should be rejected")
	}
}

func TestValueConversions(t *testing.T) {
	config, err := ParseDSN("iotdb://user:secret@localhost/telemetry?precision=ms")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		typeName string
		raw      string
		want     any
	}{
		{typeName: "INT32", raw: "2147483647", want: int64(2147483647)},
		{typeName: "DOUBLE", raw: "21.5", want: float64(21.5)},
		{typeName: "STRING", raw: `"sensor-1"`, want: "sensor-1"},
		{typeName: "BLOB", raw: `"0x00ff41"`, want: []byte{0, 0xff, 0x41}},
		{typeName: "DATE", raw: `"2025-02-16"`, want: "2025-02-16"},
	}
	for _, test := range tests {
		t.Run(test.typeName, func(t *testing.T) {
			got, err := convertValue([]byte(test.raw), test.typeName, config.TimestampPrecision, config.Location)
			if err != nil {
				t.Fatal(err)
			}
			if expected, ok := test.want.([]byte); ok {
				if actual, ok := got.([]byte); !ok || !reflect.DeepEqual(actual, expected) {
					t.Fatalf("value = %#v, want %#v", got, expected)
				}
				return
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("value = %#v (%T), want %#v (%T)", got, got, test.want, test.want)
			}
		})
	}
	if got, err := convertValue([]byte("null"), "FLOAT", config.TimestampPrecision, config.Location); err != nil || got != nil {
		t.Fatalf("NULL conversion = %#v, %v", got, err)
	}
}

func openTestDB(t *testing.T, serverURL, database string) (*sql.DB, error) {
	t.Helper()
	hostPort := strings.TrimPrefix(serverURL, "http://")
	dsn := fmt.Sprintf("iotdb://sensor:p%%40ss@%s/%s", hostPort, database)
	connector, err := (&Driver{}).OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}

func jsonNewDecoder(reader io.Reader, target any) error {
	return json.NewDecoder(reader).Decode(target)
}
