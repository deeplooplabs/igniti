package sqlstarter

import (
	"reflect"
	"slices"
	"testing"
	"time"

	orbitsql "github.com/deeplooplabs/orbit/contrib/sql"
)

// Database.config 把 pool 下的字段搬到 orbitsql.Config 的平铺字段上，零值原样透传。
func TestDatabase_Config(t *testing.T) {
	in := Database{
		Driver: "mysql",
		DSN:    "user:pass@tcp(db:3306)/app",
		Pool: Pool{
			MaxOpenConns:    7,
			MaxIdleConns:    3,
			ConnMaxLifetime: time.Minute,
			ConnMaxIdleTime: 30 * time.Second,
		},
	}
	want := orbitsql.Config{
		Driver:          "mysql",
		DSN:             "user:pass@tcp(db:3306)/app",
		MaxOpenConns:    7,
		MaxIdleConns:    3,
		ConnMaxLifetime: time.Minute,
		ConnMaxIdleTime: 30 * time.Second,
	}
	if got := in.config(); !reflect.DeepEqual(got, want) {
		t.Errorf("config() = %+v\nwant %+v", got, want)
	}
	bare := Database{Driver: "mysql", DSN: "x"}
	if got, want := bare.config(), (orbitsql.Config{Driver: "mysql", DSN: "x"}); !reflect.DeepEqual(got, want) {
		t.Errorf("零值 pool: config() = %+v\nwant %+v", got, want)
	}
}

// Pool 必须与 orbitsql.Config 的连接池字段逐项对应（名字、yaml tag、json tag）：
// 那边加了字段，这边要跟上，否则 YAML 里写了却静默不生效。
func TestPool_MirrorsOrbitSQLConfig(t *testing.T) {
	all := fieldsOf(reflect.TypeFor[orbitsql.Config]())
	if len(all) < 2 || all[0].name != "Driver" || all[1].name != "DSN" {
		t.Fatalf("orbitsql.Config 的字段布局变了，先更新这个测试：%v", all)
	}
	if got, want := fieldsOf(reflect.TypeFor[Pool]()), all[2:]; !slices.Equal(got, want) {
		t.Errorf("Pool 的字段 = %v\nwant orbitsql.Config 去掉 Driver / DSN: %v", got, want)
	}
}

type field struct{ name, yaml, json string }

func fieldsOf(t reflect.Type) []field {
	out := make([]field, 0, t.NumField())
	for i := range t.NumField() {
		f := t.Field(i)
		out = append(out, field{f.Name, f.Tag.Get("yaml"), f.Tag.Get("json")})
	}
	return out
}
