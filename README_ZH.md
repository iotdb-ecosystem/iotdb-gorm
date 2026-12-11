# GORM REST 适配器

独立的 Go SQL 驱动与 GORM 方言，通过 REST API 访问时序数据，同时支持层级路径和关系表，不影响上游方言。

## 安装

```sh
go get github.com/iotdbeco/iotdb-gorm
```

## 配置

DSN 中的用户名和密码需按 URL 规则转义。关系表模式在路径中指定数据库；层级模式使用 `?model=tree`，且不带数据库路径。

```text
iotdb://user:password@host:18080/telemetry
iotdb://user:password@host:18080/?model=tree
```

打开方言后按所选模型配置结构体。关系表模式中，用 `iotdb:"time"` 标记时间列，可用 `iotdb:"tag"` 或 `iotdb:"attribute"` 标记标识列；未标记的数据列按字段处理。

```go
type Reading struct {
    Time        time.Time `gorm:"column:time;primaryKey" iotdb:"time"`
    Device      string    `gorm:"primaryKey" iotdb:"tag"`
    Temperature float64   `iotdb:"field"`
}

func (Reading) TableName() string { return "readings" }

db, err := gorm.Open(iotdb.Open(os.Getenv("IOTDB_DSN")), &gorm.Config{})
```

表迁移会创建缺失的表，不会修改已有表结构。层级模式的结构变更请使用显式 SQL。REST 接口不提供事务、自动生成的 ID 或受影响行数。

## 测试

```sh
go test ./...
```

独立适配器无需本地原生客户端库。设置 `IOTDB_TEST_DSN` 后可选执行远程烟测。

## 上游来源

本项目是 [`thinkgos/tdengine-gorm`](https://github.com/thinkgos/tdengine-gorm) 的 Apache IoTDB 对应实现，该上游是面向 TDengine 的 ORM 集成。上游采用 MIT 协议，本项目改编自上游的部分沿用该协议，署名见 [NOTICE](NOTICE)。
