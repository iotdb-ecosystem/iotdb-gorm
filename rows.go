package iotdb

import (
	"database/sql/driver"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"time"
)

type rows struct {
	mu       sync.Mutex
	columns  []string
	types    []string
	values   [][]driver.Value
	position int
	closed   bool
}

func newRows(response *queryResponse, config Config) (*rows, error) {
	if response.ColumnNames == nil || response.DataTypes == nil || response.Values == nil {
		return nil, fmt.Errorf("IoTDB Table query response must contain column_names, data_types, and values")
	}
	if len(response.Values) > config.RowLimit {
		return nil, fmt.Errorf("IoTDB query returned more than row_limit %d", config.RowLimit)
	}
	if len(response.ColumnNames) != len(response.DataTypes) {
		return nil, fmt.Errorf("IoTDB returned %d column names but %d data types", len(response.ColumnNames), len(response.DataTypes))
	}
	result := &rows{
		columns: append([]string(nil), response.ColumnNames...),
		types:   append([]string(nil), response.DataTypes...),
		values:  make([][]driver.Value, len(response.Values)),
	}
	for rowIndex, rawRow := range response.Values {
		if len(rawRow) != len(result.columns) {
			return nil, fmt.Errorf("IoTDB row %d has %d values for %d columns", rowIndex, len(rawRow), len(result.columns))
		}
		row := make([]driver.Value, len(rawRow))
		for columnIndex, rawValue := range rawRow {
			value, err := convertValue(rawValue, result.types[columnIndex], config.TimestampPrecision, config.Location)
			if err != nil {
				return nil, fmt.Errorf("convert IoTDB row %d column %q: %w", rowIndex, result.columns[columnIndex], err)
			}
			row[columnIndex] = value
		}
		result.values[rowIndex] = row
	}
	return result, nil
}

func (r *rows) Columns() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.columns...)
}

func (r *rows) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.values = nil
	return nil
}

func (r *rows) Next(destination []driver.Value) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.position >= len(r.values) {
		return io.EOF
	}
	if len(destination) != len(r.columns) {
		return fmt.Errorf("destination has %d values for %d IoTDB columns", len(destination), len(r.columns))
	}
	copy(destination, r.values[r.position])
	r.position++
	return nil
}

func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.types) {
		return ""
	}
	return strings.ToUpper(r.types[index])
}

func (r *rows) ColumnTypeScanType(index int) reflect.Type {
	if index < 0 || index >= len(r.types) {
		return reflect.TypeOf(new(any)).Elem()
	}
	switch strings.ToUpper(r.types[index]) {
	case "BOOLEAN", "BOOL":
		return reflect.TypeOf(false)
	case "TINYINT", "SMALLINT", "INT32", "INT64", "INT", "BIGINT":
		return reflect.TypeOf(int64(0))
	case "FLOAT", "DOUBLE":
		return reflect.TypeOf(float64(0))
	case "TIMESTAMP":
		return reflect.TypeOf(time.Time{})
	case "BLOB":
		return reflect.TypeOf([]byte(nil))
	case "STRING", "TEXT", "DATE":
		return reflect.TypeOf("")
	default:
		return reflect.TypeOf(new(any)).Elem()
	}
}

func (*rows) ColumnTypeNullable(int) (bool, bool) {
	return false, false
}

func (*rows) ColumnTypeLength(int) (int64, bool) {
	return 0, false
}

func (*rows) HasNextResultSet() bool {
	return false
}

func (*rows) NextResultSet() error {
	return io.EOF
}

var (
	_ driver.Rows                           = (*rows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
	_ driver.RowsColumnTypeScanType         = (*rows)(nil)
	_ driver.RowsColumnTypeNullable         = (*rows)(nil)
	_ driver.RowsColumnTypeLength           = (*rows)(nil)
	_ driver.RowsNextResultSet              = (*rows)(nil)
)
