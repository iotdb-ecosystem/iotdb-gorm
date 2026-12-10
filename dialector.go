package iotdb

import (
	"database/sql"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

var _ gorm.Dialector = Dialector{}

// Open configures the IoTDB Table REST dialector for gorm.Open.
func Open(dsn string) gorm.Dialector { return Dialector{DSN: dsn} }

// Dialector is the GORM dialector for IoTDB's relational Table model.
// It uses the IoTDB Table REST v1 API through database/sql.
type Dialector struct {
	DriverName string
	DSN        string
	Conn       gorm.ConnPool
}

func (Dialector) Name() string {
	return "iotdb"
}

func (dialect Dialector) Initialize(db *gorm.DB) error {
	if dialect.DriverName == "" {
		dialect.DriverName = DefaultDriverName
	}
	db.SkipDefaultTransaction = true
	db.DisableNestedTransaction = true
	db.DisableForeignKeyConstraintWhenMigrating = true
	if dialect.Conn != nil {
		db.ConnPool = dialect.Conn
	} else {
		conn, err := sql.Open(dialect.DriverName, dialect.DSN)
		if err != nil {
			return err
		}
		db.ConnPool = conn
	}
	callbacks.RegisterDefaultCallbacks(db, &callbacks.Config{
		CreateClauses: []string{"INSERT", "VALUES", "ON CONFLICT"},
	})
	for name, builder := range dialect.ClauseBuilders() {
		db.ClauseBuilders[name] = builder
	}
	return nil
}

func (Dialector) ClauseBuilders() map[string]clause.ClauseBuilder {
	return map[string]clause.ClauseBuilder{
		"FOR": func(c clause.Clause, builder clause.Builder) {
			if _, ok := c.Expression.(clause.Locking); ok {
				return
			}
			c.Build(builder)
		},
	}
}

func (Dialector) DefaultValueOf(*schema.Field) clause.Expression {
	return clause.Expr{SQL: "NULL"}
}

func (dialect Dialector) Migrator(db *gorm.DB) gorm.Migrator {
	return Migrator{Migrator: migrator.Migrator{Config: migrator.Config{
		DB:        db,
		Dialector: dialect,
	}}, Dialector: dialect}
}

func (Dialector) BindVarTo(writer clause.Writer, _ *gorm.Statement, _ any) {
	writer.WriteByte('?')
}

func (Dialector) QuoteTo(writer clause.Writer, value string) {
	quoteIdentifierTo(writer, value)
}

func (Dialector) Explain(sqlText string, vars ...any) string {
	return logger.ExplainSQL(sqlText, nil, "'", vars...)
}

func (Dialector) DataTypeOf(field *schema.Field) string {
	switch field.DataType {
	case schema.Bool:
		return "BOOLEAN"
	case schema.Int, schema.Uint:
		if field.Size > 32 {
			return "INT64"
		}
		return "INT32"
	case schema.Float:
		if field.Size <= 32 {
			return "FLOAT"
		}
		return "DOUBLE"
	case schema.String:
		return "STRING"
	case schema.Time:
		return "TIMESTAMP"
	case schema.Bytes:
		return "BLOB"
	default:
		return string(field.DataType)
	}
}

func quoteIdentifierTo(writer clause.Writer, value string) {
	for index, part := range strings.Split(value, ".") {
		if index > 0 {
			writer.WriteByte('.')
		}
		writer.WriteByte('"')
		writer.WriteString(strings.ReplaceAll(part, `"`, `""`))
		writer.WriteByte('"')
	}
}

func (Dialector) SavePoint(*gorm.DB, string) error {
	return ErrTransactionsNotSupported
}

func (Dialector) RollbackTo(*gorm.DB, string) error {
	return ErrTransactionsNotSupported
}

// Migrator creates Table-model tables. AutoMigrate is idempotent for
// missing tables; it does not alter the schema of an existing table.
type Migrator struct {
	migrator.Migrator
	Dialector Dialector
}

func (m Migrator) AutoMigrate(values ...any) error {
	if err := m.ensureTableModel(); err != nil {
		return err
	}
	return m.CreateTable(values...)
}

func (m Migrator) CreateTable(values ...any) error {
	if err := m.ensureTableModel(); err != nil {
		return err
	}
	for _, value := range values {
		stmt := &gorm.Statement{DB: m.DB}
		if err := stmt.Parse(value); err != nil {
			return err
		}
		definitions := make([]string, 0, len(stmt.Schema.Fields))
		timeColumns := 0
		for _, field := range stmt.Schema.Fields {
			if field.DBName == "" {
				continue
			}
			role := field.StructField.Tag.Get("iotdb")
			if role == "" && field.DataType == schema.Time && field.DBName == "time" {
				role = "time"
			}
			if role == "" {
				role = "field"
			}
			role = strings.ToUpper(role)
			switch role {
			case "TIME":
				if field.DataType != schema.Time && field.DataType != "TIMESTAMP" {
					return fmt.Errorf("IoTDB TIME column %q must use a timestamp Go type", field.DBName)
				}
				timeColumns++
			case "TAG", "ATTRIBUTE":
				if field.DataType != schema.String {
					return fmt.Errorf("IoTDB %s column %q must use a string Go type", role, field.DBName)
				}
			case "FIELD":
			default:
				return fmt.Errorf("invalid iotdb column role %q on field %q", role, field.Name)
			}
			var definition strings.Builder
			quoteIdentifierTo(&definition, field.DBName)
			definition.WriteByte(' ')
			definition.WriteString(m.Dialector.DataTypeOf(field))
			definition.WriteByte(' ')
			definition.WriteString(role)
			definitions = append(definitions, definition.String())
		}
		if timeColumns != 1 {
			return fmt.Errorf("IoTDB Table model requires exactly one iotdb TIME column; found %d", timeColumns)
		}
		var query strings.Builder
		query.WriteString("CREATE TABLE IF NOT EXISTS ")
		quoteIdentifierTo(&query, stmt.Schema.Table)
		query.WriteString(" (")
		query.WriteString(strings.Join(definitions, ", "))
		query.WriteByte(')')
		if err := m.DB.Exec(query.String()).Error; err != nil {
			return err
		}
	}
	return nil
}

func (m Migrator) HasTable(value any) bool {
	if m.ensureTableModel() != nil {
		return false
	}
	table, err := m.tableName(value)
	if err != nil {
		return false
	}
	var query strings.Builder
	query.WriteString("SELECT * FROM ")
	quoteIdentifierTo(&query, table)
	query.WriteString(" LIMIT 0")
	rows, err := m.DB.Raw(query.String()).Rows()
	if err != nil {
		return false
	}
	_ = rows.Close()
	return true
}

func (m Migrator) DropTable(values ...any) error {
	if err := m.ensureTableModel(); err != nil {
		return err
	}
	for _, value := range values {
		table, err := m.tableName(value)
		if err != nil {
			return err
		}
		var query strings.Builder
		query.WriteString("DROP TABLE IF EXISTS ")
		quoteIdentifierTo(&query, table)
		if err := m.DB.Exec(query.String()).Error; err != nil {
			return err
		}
	}
	return nil
}

func (m Migrator) GetTables() ([]string, error) {
	if err := m.ensureTableModel(); err != nil {
		return nil, err
	}
	rows, err := m.DB.Raw("SHOW TABLES").Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tables := make([]string, 0)
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		values := make([]any, len(columns))
		destinations := make([]any, len(columns))
		for index := range values {
			destinations[index] = &values[index]
		}
		if err := rows.Scan(destinations...); err != nil {
			return nil, err
		}
		if len(values) > 0 {
			if name, ok := values[0].(string); ok {
				tables = append(tables, name)
			}
		}
	}
	return tables, rows.Err()
}

func (m Migrator) CurrentDatabase() string {
	config, err := ParseDSN(m.Dialector.DSN)
	if err != nil {
		return ""
	}
	return config.Database
}

func (m Migrator) HasColumn(value any, column string) bool {
	if m.ensureTableModel() != nil {
		return false
	}
	table, err := m.tableName(value)
	if err != nil {
		return false
	}
	var query strings.Builder
	query.WriteString("SELECT ")
	quoteIdentifierTo(&query, column)
	query.WriteString(" FROM ")
	quoteIdentifierTo(&query, table)
	query.WriteString(" LIMIT 0")
	rows, err := m.DB.Raw(query.String()).Rows()
	if err != nil {
		return false
	}
	_ = rows.Close()
	return true
}

func (m Migrator) ensureTableModel() error {
	if m.Dialector.DSN == "" {
		return nil
	}
	config, err := ParseDSN(m.Dialector.DSN)
	if err != nil {
		return err
	}
	if config.Model == TreeModel {
		return ErrTreeModelMigrationUnsupported
	}
	return nil
}

func (m Migrator) tableName(value any) (string, error) {
	if name, ok := value.(string); ok {
		return name, nil
	}
	stmt := &gorm.Statement{DB: m.DB}
	if err := stmt.Parse(value); err != nil {
		return "", err
	}
	return stmt.Schema.Table, nil
}
