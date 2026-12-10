package iotdb

import (
	"database/sql/driver"
	"errors"
)

var (
	ErrTransactionsNotSupported      = errors.New("IoTDB REST API does not support transactions")
	ErrLastInsertIDUnavailable       = errors.New("IoTDB REST API does not report a last insert ID")
	ErrRowsAffectedUnavailable       = errors.New("IoTDB REST API does not report rows affected")
	ErrTreeModelMigrationUnsupported = errors.New("Tree-model schema changes require explicit SQL")
)

type Result struct {
	Code    int
	Message string
}

func (Result) LastInsertId() (int64, error) {
	return 0, ErrLastInsertIDUnavailable
}

func (Result) RowsAffected() (int64, error) {
	return 0, ErrRowsAffectedUnavailable
}

var _ driver.Result = Result{}
