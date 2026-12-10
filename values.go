package iotdb

import (
	"bytes"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func parameterOffsets(sqlText string) []int {
	var offsets []int
	for index := 0; index < len(sqlText); index++ {
		switch sqlText[index] {
		case '?':
			offsets = append(offsets, index)
		case '\'', '"', '`':
			quote := sqlText[index]
			for index++; index < len(sqlText); index++ {
				if sqlText[index] == quote {
					if index+1 == len(sqlText) || sqlText[index+1] != quote {
						break
					}
					index++
				}
			}
		case '-':
			if strings.HasPrefix(sqlText[index:], "--") {
				end := strings.IndexAny(sqlText[index+2:], "\r\n")
				if end < 0 {
					return offsets
				}
				index += end + 2
			}
		case '/':
			if strings.HasPrefix(sqlText[index:], "/*") {
				end := strings.Index(sqlText[index+2:], "*/")
				if end < 0 {
					return offsets
				}
				index += end + 3
			}
		}
	}
	return offsets
}

func interpolateParams(sqlText string, args []driver.NamedValue, config Config) (string, error) {
	if len(sqlText) > maxSQLLength {
		return "", fmt.Errorf("IoTDB SQL statement exceeds %d bytes", maxSQLLength)
	}
	offsets := parameterOffsets(sqlText)
	if len(offsets) != len(args) {
		return "", fmt.Errorf("IoTDB SQL has %d positional parameters but received %d values", len(offsets), len(args))
	}
	var output strings.Builder
	start := 0
	for index, offset := range offsets {
		if args[index].Name != "" || args[index].Ordinal != index+1 {
			return "", fmt.Errorf("IoTDB REST driver supports positional ? parameters only")
		}
		value, err := driver.DefaultParameterConverter.ConvertValue(args[index].Value)
		if err != nil {
			return "", fmt.Errorf("convert IoTDB parameter %d: %w", index+1, err)
		}
		literal, err := parameterLiteral(value, config)
		if err != nil {
			return "", fmt.Errorf("encode IoTDB parameter %d: %w", index+1, err)
		}
		output.WriteString(sqlText[start:offset])
		output.WriteString(literal)
		start = offset + 1
		if output.Len() > maxSQLLength {
			return "", fmt.Errorf("IoTDB SQL statement exceeds %d bytes", maxSQLLength)
		}
	}
	output.WriteString(sqlText[start:])
	if output.Len() > maxSQLLength {
		return "", fmt.Errorf("IoTDB SQL statement exceeds %d bytes", maxSQLLength)
	}
	return output.String(), nil
}

func parameterLiteral(value driver.Value, config Config) (string, error) {
	switch typed := value.(type) {
	case nil:
		return "NULL", nil
	case int64:
		return strconv.FormatInt(typed, 10), nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return "", errors.New("non-finite floating point values are not supported")
		}
		return strconv.FormatFloat(typed, 'g', -1, 64), nil
	case bool:
		return strconv.FormatBool(typed), nil
	case time.Time:
		if typed.Year() < 1 || typed.Year() > 9999 {
			return "", errors.New("time outside the Table datetime literal range")
		}
		return typed.UTC().Truncate(config.TimestampPrecision.duration()).Format("2006-01-02T15:04:05.999999999-07:00"), nil
	case string:
		if !utf8.ValidString(typed) {
			return "", errors.New("string is not valid UTF-8; use []byte for BLOB")
		}
		if len(typed) > maxSQLLength {
			return "", errors.New("string exceeds maximum SQL size")
		}
		return quoteString(typed), nil
	case []byte:
		if typed == nil {
			return "NULL", nil
		}
		if len(typed) > maxSQLLength/2 {
			return "", errors.New("BLOB exceeds maximum SQL size")
		}
		return "X'" + hex.EncodeToString(typed) + "'", nil
	default:
		return "", fmt.Errorf("unsupported IoTDB parameter type %T", value)
	}
}

func quoteString(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func (precision TimestampPrecision) duration() time.Duration {
	switch precision {
	case PrecisionMicroseconds:
		return time.Microsecond
	case PrecisionNanoseconds:
		return time.Nanosecond
	default:
		return time.Millisecond
	}
}

func convertValue(raw json.RawMessage, dataType string, precision TimestampPrecision, location *time.Location) (driver.Value, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	switch strings.ToUpper(dataType) {
	case "BOOLEAN", "BOOL":
		var value bool
		if err := json.Unmarshal(trimmed, &value); err != nil {
			return nil, fmt.Errorf("expected BOOLEAN value: %w", err)
		}
		return value, nil
	case "TINYINT", "SMALLINT", "INT32", "INT64", "INT", "BIGINT":
		value, err := jsonInteger(trimmed)
		if err != nil {
			return nil, fmt.Errorf("expected integer value: %w", err)
		}
		return value, nil
	case "FLOAT", "DOUBLE":
		var value float64
		if err := json.Unmarshal(trimmed, &value); err != nil {
			var text string
			if stringErr := json.Unmarshal(trimmed, &text); stringErr != nil {
				return nil, fmt.Errorf("expected floating point value: %w", err)
			}
			parsed, parseErr := strconv.ParseFloat(text, 64)
			if parseErr != nil {
				return nil, fmt.Errorf("expected floating point value: %w", parseErr)
			}
			value = parsed
		}
		return value, nil
	case "TIMESTAMP":
		return convertTimestamp(trimmed, precision, location)
	case "BLOB":
		var value string
		if err := json.Unmarshal(trimmed, &value); err != nil {
			return nil, fmt.Errorf("expected BLOB value: %w", err)
		}
		if !strings.HasPrefix(strings.ToLower(value), "0x") {
			return nil, errors.New("expected BLOB in 0x hexadecimal format")
		}
		return hex.DecodeString(value[2:])
	case "STRING", "TEXT", "DATE":
		var value string
		if err := json.Unmarshal(trimmed, &value); err != nil {
			return nil, fmt.Errorf("expected string value for %s: %w", dataType, err)
		}
		return value, nil
	default:
		return genericValue(trimmed)
	}
}

func jsonInteger(raw []byte) (int64, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var number json.Number
	if err := decoder.Decode(&number); err == nil {
		if value, parseErr := number.Int64(); parseErr == nil {
			return value, nil
		}
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return strconv.ParseInt(text, 10, 64)
	}
	return 0, errors.New("invalid integer")
}

func convertTimestamp(raw []byte, precision TimestampPrecision, location *time.Location) (driver.Value, error) {
	if location == nil {
		location = time.UTC
	}
	if value, err := jsonInteger(raw); err == nil {
		nanosPerUnit := int64(precision.duration())
		unitsPerSecond := int64(time.Second) / nanosPerUnit
		seconds := value / unitsPerSecond
		nanos := value % unitsPerSecond * nanosPerUnit
		return time.Unix(seconds, nanos).In(location), nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil, fmt.Errorf("expected TIMESTAMP value: %w", err)
	}
	if value, err := strconv.ParseInt(text, 10, 64); err == nil {
		return convertTimestamp([]byte(strconv.FormatInt(value, 10)), precision, location)
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05"} {
		var parsed time.Time
		var err error
		if layout == time.RFC3339Nano {
			parsed, err = time.Parse(layout, text)
		} else {
			parsed, err = time.ParseInLocation(layout, text, location)
		}
		if err == nil {
			return parsed.In(location), nil
		}
	}
	return nil, fmt.Errorf("unrecognized TIMESTAMP value %q", text)
}

func genericValue(raw []byte) (driver.Value, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	switch typed := value.(type) {
	case nil, bool, string:
		return typed, nil
	case json.Number:
		if integer, err := typed.Int64(); err == nil {
			return integer, nil
		}
		return typed.Float64()
	case []any, map[string]any:
		return string(raw), nil
	default:
		return nil, fmt.Errorf("unsupported IoTDB value type %T", value)
	}
}
