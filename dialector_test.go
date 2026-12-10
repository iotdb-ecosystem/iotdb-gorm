package iotdb_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iotdbeco/iotdb-gorm"
	"gorm.io/gorm"
)

type restReading struct {
	Time        time.Time `gorm:"column:time;primaryKey" iotdb:"time"`
	Device      string    `gorm:"primaryKey" iotdb:"tag"`
	Temperature float64   `iotdb:"field"`
}

func (restReading) TableName() string {
	return "readings"
}

func TestIoTDBDialectTableRESTLifecycle(t *testing.T) {
	var mu sync.Mutex
	var statements []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/ping" {
			writer.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(writer, `{"code":200,"message":"SUCCESS_STATUS"}`)
			return
		}
		if request.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type = %q", request.Header.Get("Content-Type"))
		}
		if username, password, ok := request.BasicAuth(); !ok || username != "root" || password != "root" {
			t.Errorf("unexpected Basic auth for %s", request.URL.Path)
		}
		defer request.Body.Close()
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/rest/table/v1/nonQuery":
			var body struct {
				Database string `json:"database"`
				SQL      string `json:"sql"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode non-query body: %v", err)
			}
			if body.Database != "telemetry" {
				t.Errorf("database = %q", body.Database)
			}
			mu.Lock()
			statements = append(statements, body.SQL)
			mu.Unlock()
			_, _ = io.WriteString(writer, `{"code":200,"message":"SUCCESS_STATUS"}`)
		case "/rest/table/v1/query":
			var body struct {
				Database string `json:"database"`
				SQL      string `json:"sql"`
				RowLimit int    `json:"row_limit"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode query body: %v", err)
			}
			if body.Database != "telemetry" || body.RowLimit != 1000 {
				t.Errorf("query database/row_limit = %q/%d", body.Database, body.RowLimit)
			}
			if !strings.Contains(body.SQL, "WHERE") || !strings.Contains(body.SQL, "'sensor-a'") {
				t.Errorf("query SQL = %q", body.SQL)
			}
			_, _ = io.WriteString(writer, `{"column_names":["time","device","temperature"],"data_types":["TIMESTAMP","STRING","DOUBLE"],"values":[[1739702535000,"sensor-a",21.5]]}`)
		default:
			t.Errorf("unexpected REST path: %s", request.URL.Path)
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	dsn := "iotdb://root:root@" + strings.TrimPrefix(server.URL, "http://") + "/telemetry"
	db, err := gorm.Open(iotdb.Open(dsn), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	if db.Dialector.Name() != "iotdb" {
		t.Fatalf("dialector name = %q", db.Dialector.Name())
	}
	if err := db.AutoMigrate(&restReading{}); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	wantTime := time.Date(2025, 2, 16, 10, 42, 15, 0, time.UTC)
	if err := db.Create(&restReading{Time: wantTime, Device: "sensor-a", Temperature: 21.5}).Error; err != nil {
		t.Fatalf("Create: %v", err)
	}
	var got restReading
	if err := db.Where("device = ?", "sensor-a").First(&got).Error; err != nil {
		t.Fatalf("First: %v", err)
	}
	if !got.Time.Equal(wantTime) || got.Device != "sensor-a" || got.Temperature != 21.5 {
		t.Fatalf("read row = %+v", got)
	}
	if err := db.Migrator().DropTable(&restReading{}); err != nil {
		t.Fatalf("DropTable: %v", err)
	}
	if got := db.Migrator().CurrentDatabase(); got != "telemetry" {
		t.Fatalf("CurrentDatabase() = %q", got)
	}
	if len(statements) != 3 {
		t.Fatalf("non-query SQL statements = %v", statements)
	}
	if !strings.Contains(statements[0], `"time" TIMESTAMP TIME`) || !strings.Contains(statements[0], `"device" STRING TAG`) || !strings.Contains(statements[0], `"temperature" DOUBLE FIELD`) {
		t.Fatalf("create table SQL = %q", statements[0])
	}
	if !strings.HasPrefix(statements[1], `INSERT INTO "readings"`) {
		t.Fatalf("insert SQL = %q", statements[1])
	}
	if !strings.Contains(statements[1], "2025-02-16T10:42:15+00:00") {
		t.Fatalf("insert timestamp literal = %q", statements[1])
	}
	if !strings.HasPrefix(statements[2], `DROP TABLE IF EXISTS "readings"`) {
		t.Fatalf("drop SQL = %q", statements[2])
	}
}

func TestIoTDBDialectQuotesIdentifiers(t *testing.T) {
	var quoted strings.Builder
	iotdb.Dialector{}.QuoteTo(&quoted, `select.device"name`)
	if got, want := quoted.String(), `"select"."device""name"`; got != want {
		t.Fatalf("quoted identifier = %q, want %q", got, want)
	}
}

func TestIoTDBTreeDialectorRejectsTableMigrations(t *testing.T) {
	dsn := "iotdb://root:root@127.0.0.1:18080/?model=tree"
	db, err := gorm.Open(iotdb.Open(dsn), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()

	if err := db.AutoMigrate(&restReading{}); !errors.Is(err, iotdb.ErrTreeModelMigrationUnsupported) {
		t.Fatalf("AutoMigrate error = %v", err)
	}
	if err := db.Migrator().DropTable(&restReading{}); !errors.Is(err, iotdb.ErrTreeModelMigrationUnsupported) {
		t.Fatalf("DropTable error = %v", err)
	}
}
