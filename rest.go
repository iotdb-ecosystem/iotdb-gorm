package iotdb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const (
	tableQueryEndpoint    = "/rest/table/v1/query"
	tableNonQueryEndpoint = "/rest/table/v1/nonQuery"
	treeQueryEndpoint     = "/rest/v1/query"
	treeNonQueryEndpoint  = "/rest/v1/nonQuery"
	pingEndpoint          = "/ping"
)

type queryRequest struct {
	Database string `json:"database"`
	SQL      string `json:"sql"`
	RowLimit int    `json:"row_limit,omitempty"`
}

type treeSQLRequest struct {
	SQL string `json:"sql"`
}

type nonQueryRequest struct {
	SQL      string `json:"sql"`
	Database string `json:"database,omitempty"`
}

type responseEnvelope struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type queryResponse struct {
	ColumnNames []string            `json:"column_names"`
	DataTypes   []string            `json:"data_types"`
	Values      [][]json.RawMessage `json:"values"`
}

func (response *queryResponse) UnmarshalJSON(data []byte) error {
	var payload struct {
		ColumnNames      []string            `json:"column_names"`
		ColumnNamesCamel []string            `json:"columnNames"`
		DataTypes        []string            `json:"data_types"`
		DataTypesCamel   []string            `json:"dataTypes"`
		DataTypesSnake   []string            `json:"column_types"`
		ColumnTypes      []string            `json:"columnTypes"`
		Values           [][]json.RawMessage `json:"values"`
		Data             *struct {
			ColumnNames      []string            `json:"column_names"`
			ColumnNamesCamel []string            `json:"columnNames"`
			DataTypes        []string            `json:"data_types"`
			DataTypesCamel   []string            `json:"dataTypes"`
			DataTypesSnake   []string            `json:"column_types"`
			ColumnTypes      []string            `json:"columnTypes"`
			Values           [][]json.RawMessage `json:"values"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	if payload.Data != nil {
		payload.ColumnNames = payload.Data.ColumnNames
		payload.ColumnNamesCamel = payload.Data.ColumnNamesCamel
		payload.DataTypes = payload.Data.DataTypes
		payload.DataTypesCamel = payload.Data.DataTypesCamel
		payload.DataTypesSnake = payload.Data.DataTypesSnake
		payload.ColumnTypes = payload.Data.ColumnTypes
		payload.Values = payload.Data.Values
	}
	response.ColumnNames = payload.ColumnNames
	if response.ColumnNames == nil {
		response.ColumnNames = payload.ColumnNamesCamel
	}
	response.DataTypes = payload.DataTypes
	if response.DataTypes == nil {
		response.DataTypes = payload.DataTypesCamel
	}
	if response.DataTypes == nil {
		response.DataTypes = payload.DataTypesSnake
	}
	if response.DataTypes == nil {
		response.DataTypes = payload.ColumnTypes
	}
	response.Values = payload.Values
	return nil
}

func (response *queryResponse) normalizeTreeColumnNames() {
	for index, name := range response.ColumnNames {
		name = strings.TrimSpace(name)
		if strings.EqualFold(name, "time") {
			response.ColumnNames[index] = "time"
			continue
		}
		if strings.HasPrefix(strings.ToLower(name), "root.") {
			if separator := strings.LastIndexByte(name, '.'); separator >= 0 && separator < len(name)-1 {
				name = name[separator+1:]
			}
		}
		response.ColumnNames[index] = name
	}
}

// RESTError reports an HTTP or IoTDB application error returned by Table REST.
type RESTError struct {
	HTTPStatus int
	Code       int
	Message    string
}

func (e *RESTError) Error() string {
	message := e.Message
	if message == "" {
		message = "request failed"
	}
	if e.Code != 0 {
		return fmt.Sprintf("IoTDB REST error code %d (HTTP %d): %s", e.Code, e.HTTPStatus, message)
	}
	return fmt.Sprintf("IoTDB REST request failed (HTTP %d): %s", e.HTTPStatus, message)
}

func (c *Conn) postJSON(ctx context.Context, endpoint string, payload any, output any, requireCode bool) (responseEnvelope, error) {
	requestBody, err := json.Marshal(payload)
	if err != nil {
		return responseEnvelope{}, fmt.Errorf("encode IoTDB REST request: %w", err)
	}
	body, status, err := c.doHTTP(ctx, http.MethodPost, endpoint, bytes.NewReader(requestBody), true)
	if err != nil {
		return responseEnvelope{}, err
	}
	var envelope responseEnvelope
	_ = json.Unmarshal(body, &envelope)
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return envelope, &RESTError{HTTPStatus: status, Code: envelope.Code, Message: envelope.Message}
	}
	if envelope.Code != 0 && envelope.Code != http.StatusOK {
		return envelope, &RESTError{HTTPStatus: status, Code: envelope.Code, Message: envelope.Message}
	}
	if requireCode && envelope.Code != http.StatusOK {
		return envelope, &RESTError{HTTPStatus: status, Message: "response did not contain code 200"}
	}
	if output != nil {
		if err := json.Unmarshal(body, output); err != nil {
			return envelope, fmt.Errorf("decode IoTDB REST response: %w", err)
		}
	}
	return envelope, nil
}

func (c *Conn) ping(ctx context.Context) error {
	body, status, err := c.doHTTP(ctx, http.MethodGet, pingEndpoint, nil, false)
	if err != nil {
		return err
	}
	var envelope responseEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("decode IoTDB REST ping response: %w", err)
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices || envelope.Code != http.StatusOK {
		return &RESTError{HTTPStatus: status, Code: envelope.Code, Message: envelope.Message}
	}
	return nil
}

func (c *Conn) queryEndpoint() string {
	if c.config.Model == TreeModel {
		return treeQueryEndpoint
	}
	return tableQueryEndpoint
}

func (c *Conn) nonQueryEndpoint() string {
	if c.config.Model == TreeModel {
		return treeNonQueryEndpoint
	}
	return tableNonQueryEndpoint
}

func (c *Conn) doHTTP(ctx context.Context, method, endpoint string, body io.Reader, authenticate bool) ([]byte, int, error) {
	if err := c.checkOpen(); err != nil {
		return nil, 0, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	target := *c.config.BaseURL
	target.Path = strings.TrimRight(target.Path, "/") + endpoint
	target.RawPath = ""
	request, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return nil, 0, fmt.Errorf("create IoTDB REST request: %w", err)
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if authenticate {
		request.SetBasicAuth(c.config.Username, c.config.Password)
	}

	response, err := c.client.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseLength+1))
	if err != nil {
		return nil, response.StatusCode, fmt.Errorf("read IoTDB REST response: %w", err)
	}
	if int64(len(data)) > maxResponseLength {
		return nil, response.StatusCode, fmt.Errorf("IoTDB REST response exceeds %d bytes", maxResponseLength)
	}
	return data, response.StatusCode, nil
}
