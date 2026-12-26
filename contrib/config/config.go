// Package config 提供 ignite 的配置契约：
//
//   - 静态配置：Load 把默认值、文件、环境变量一次性合并成强类型的不可变值。
//   - 动态配置：Store[T] 持有不可变快照，可原子替换；Source 负责监听来源，
//     WatchUnit 把"监听 + 解码 + 校验 + 替换"包成一个 ignite.Unit。
//
// 判定标准只有一条：这个值变了需要重建组件吗？需要 → 静态（端口、DSN、broker）；
// 不需要 → 动态（日志级别、限流阈值、超时、特性开关）。
// 静态传 T、动态传 *Store[T]，在构造函数签名上就能看出来。
//
// 不 import ignite：WatchUnit 返回的具体类型只要有 Run/Shutdown 就满足 Unit。
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Option 配置 Load。
type Option func(*options)

type options struct {
	file string
	env  bool
}

// WithFile 声明配置文件路径。路径非空时文件必须存在；未知键报错。
func WithFile(path string) Option {
	return func(o *options) { o.file = path }
}

// WithoutEnv 关闭环境变量覆盖（默认开启）。
func WithoutEnv() Option {
	return func(o *options) { o.env = false }
}

// Load 把默认值、文件、环境变量合并成一个配置值。
//
// 优先级只有一句：defaults < 文件 < 环境变量。
// 命令行参数不在这里处理 —— 由 main 解析后显式覆盖。
//
// 环境变量用完整名写在 tag 里（env:"APP_HTTP_ADDR"），可直接全局搜索定位；
// 未知的环境变量不检查（容器里有一堆系统变量），未知的配置文件键报错。
func Load[T any](defaults T, opts ...Option) (T, error) {
	o := &options{env: true}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}

	cfg := defaults

	if o.file != "" {
		raw, err := os.ReadFile(o.file)
		if err != nil {
			return cfg, fmt.Errorf("config: read %s: %w", o.file, err)
		}
		if err := decodeFile(o.file, raw, &cfg); err != nil {
			return cfg, err
		}
	}

	if o.env {
		if err := applyEnv(reflect.ValueOf(&cfg).Elem()); err != nil {
			return cfg, err
		}
	}

	return cfg, nil
}

func decodeFile(path string, raw []byte, out any) error {
	// 格式按扩展名判断：.json 用标准 json tag，其余按 YAML 用 yaml tag。
	// 两种格式都开启未知键报错 —— 拼错 key 绝不静默 noop。
	switch strings.ToLower(filepath.Ext(path)) {
	case ".json":
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("config: parse %s: %w", path, err)
		}
		return nil
	default:
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true) // 未知键直接报错，拼错 key 绝不静默 noop
		if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("config: parse %s: %w", path, err)
		}
		return nil
	}
}

var durationType = reflect.TypeOf(time.Duration(0))

func applyEnv(v reflect.Value) error {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		fv := v.Field(i)
		if !fv.CanSet() {
			continue
		}

		tag := field.Tag.Get("env")
		if tag == "" {
			// 没有 env tag 的嵌套结构体继续递归。
			if fv.Kind() == reflect.Struct && fv.Type() != durationType {
				if err := applyEnv(fv); err != nil {
					return err
				}
			}
			continue
		}

		name, required := parseEnvTag(tag)
		if name == "" {
			continue
		}
		raw, ok := os.LookupEnv(name)
		if !ok {
			if required {
				return fmt.Errorf("config: env %s is required", name)
			}
			continue
		}
		if err := setFromString(fv, raw); err != nil {
			return fmt.Errorf("config: env %s: %w", name, err)
		}
	}
	return nil
}

func parseEnvTag(tag string) (name string, required bool) {
	parts := strings.Split(tag, ",")
	name = strings.TrimSpace(parts[0])
	for _, p := range parts[1:] {
		if strings.TrimSpace(p) == "required" {
			required = true
		}
	}
	return name, required
}

func setFromString(fv reflect.Value, raw string) error {
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		fv.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if fv.Type() == durationType {
			d, err := time.ParseDuration(raw)
			if err != nil {
				return err
			}
			fv.SetInt(int64(d))
			return nil
		}
		n, err := strconv.ParseInt(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(raw, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetFloat(f)
	case reflect.Slice:
		if fv.Type().Elem().Kind() != reflect.String {
			return fmt.Errorf("config: unsupported slice element kind %s", fv.Type().Elem().Kind())
		}
		parts := strings.Split(raw, ",")
		out := reflect.MakeSlice(fv.Type(), 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			out = reflect.Append(out, reflect.ValueOf(p).Convert(fv.Type().Elem()))
		}
		fv.Set(out)
	default:
		return fmt.Errorf("config: unsupported kind %s", fv.Kind())
	}
	return nil
}
