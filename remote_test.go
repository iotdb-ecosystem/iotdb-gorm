package iotdb_test

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/iotdbeco/iotdb-gorm"
	"gorm.io/gorm"
)

func TestRemoteGormRoundTrip(t *testing.T) {
	dsn := os.Getenv("IOTDB_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOTDB_TEST_DSN to run against an IoTDB Table REST endpoint")
	}
	endpoint, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid IOTDB_TEST_DSN")
	}
	endpoint.Path, endpoint.RawPath = "", ""
	admin, err := sql.Open(iotdb.DefaultDriverName, endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	var suffix [12]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	database := fmt.Sprintf("gorm_smoke_%x", suffix)
	if _, err := admin.Exec("CREATE DATABASE " + database); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec("DROP DATABASE " + database); err != nil {
			t.Errorf("clean up %s: %v", database, err)
		} else {
			t.Logf("Dropped %s", database)
		}
	}()
	endpoint.Path = "/" + database
	db, err := gorm.Open(iotdb.Open(endpoint.String()))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := db.AutoMigrate(&restReading{}); err != nil {
		t.Fatal(err)
	}
	want := restReading{Time: time.UnixMilli(1700000000123).UTC(), Device: "sensor-a", Temperature: 21.5}
	if err := db.Create(&want).Error; err != nil {
		t.Fatal(err)
	}
	var got restReading
	if err := db.Where("device = ?", want.Device).First(&got).Error; err != nil {
		t.Fatal(err)
	}
	if !want.Time.Equal(got.Time) || want.Device != got.Device || want.Temperature != got.Temperature {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
