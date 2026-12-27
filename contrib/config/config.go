// Package config 提供 igniti 的配置契约：
//
//   - 静态配置：Load 把默认值、文件、环境变量一次性合并成强类型的不可变值。
//     环境变量有两个入口：YAML 值里的 ${VAR} 占位符（文件引用变量，见 placeholder.go）与
//     struct tag env:"APP_HTTP_ADDR"（变量覆盖键，没有文件也能用）。
//   - 动态配置：Store[T] 持有不可变快照，可原子替换；Source 负责监听来源，
//     WatchUnit 把"监听 + 解码 + 校验 + 替换"包成一个 igniti.Unit。
//
// 判定标准只有一条：这个值变了需要重建组件吗？需要 → 静态（端口、DSN、broker）；
// 不需要 → 动态（日志级别、限流阈值、超时、特性开关）。
// 静态传 T、动态传 *Store[T]，在构造函数签名上就能看出来。
//
// 不 import igniti：WatchUnit 返回的具体类型只要有 Run/Shutdown 就满足 Unit。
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

// WithoutEnv 关闭全部环境变量读取（默认开启）：env tag 覆盖与 YAML 值里的 ${VAR} 占位符一起关闭。
// 关闭后文件里出现占位符会报错 —— 文件已声明依赖环境，不能静默留成字面量。
func WithoutEnv() Option {
	return func(o *options) { o.env = false }
}

// Load 把默认值、文件、环境变量合并成一个配置值。
//
// 优先级只有一句：defaults < 文件 < 环境变量。
// 命令行参数不在这里处理 —— 由 main 解析后显式覆盖。
//
// 环境变量有两个入口（都由 WithoutEnv 一起关闭）：
//   - env tag 用完整名写在 tag 里（env:"APP_HTTP_ADDR"），可直接全局搜索定位；
//     变量覆盖键，没有文件也能用。未设置时保留文件/默认值，",required" 时报错。
//   - YAML 值里的 ${VAR} / ${VAR:-默认值} 占位符：文件引用变量，可做值内组合；
//     未设置且没有默认值时报错（详见 placeholder.go）。
//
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
		if err := decodeFile(o.file, raw, &cfg, o.env); err != nil {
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

func decodeFile(path string, raw []byte, out any, env bool) error {
	// 格式按扩展名判断：.json 用标准 json tag，其余按 YAML 用 yaml tag。
	// 两种格式都开启未知键报错 —— 拼错 key 绝不静默 noop。
	// 占位符只在 YAML 里展开：JSON 没有节点级 API，不做文本替换。
	switch strings.ToLower(filepath.Ext(path)) {
	case ".json":
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("config: parse %s: %w", path, err)
		}
		return nil
	default:
		if err := decodeYAML(raw, out, env); err != nil {
			return fmt.Errorf("config: parse %s: %w", path, err)
		}
		return nil
	}
}

// decodeYAML 把 YAML 原文解码进 out：未知键报错；env 为 true 时先展开值里的 ${VAR} 占位符。
// Load（文件）与 YAMLDecoder（动态配置）共用这一条路径。
func decodeYAML(raw []byte, out any, env bool) error {
	if !bytes.Contains(raw, []byte("${")) {
		// 没有 ${：直接严格解码（占位符引入之前的唯一路径，行为不变）。
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true) // 未知键直接报错，拼错 key 绝不静默 noop
		if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}

	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return err
	}
	if len(doc.Content) == 0 { // 空文件或只有注释，out 保持原值
		return nil
	}

	var lookup func(string) (string, bool)
	if env {
		lookup = os.LookupEnv
	}
	if err := expandTree(&doc, lookup); err != nil {
		return err
	}
	if err := checkStructure(&doc, out); err != nil {
		return err
	}
	// 值从展开后的原文树解码：节点带着原文行号，类型错误报的就是原文的行。
	return doc.Decode(out)
}

// checkStructure 做未知键检查，只检查、不写 out。
//
// KnownFields 只能开在"字节流 → Decoder"上（Node.Decode 不支持），所以把展开后的树重新序列化
// 再严格解码。重新序列化会删空行、改缩进，但两棵树结构相同、节点一一对应：
// 并行遍历记下对应关系，报错行号就能换算回原文。
func checkStructure(doc *yaml.Node, out any) error {
	rv := reflect.ValueOf(out)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil // 交给随后的正式解码去报这个错
	}

	text, err := yaml.Marshal(doc)
	if err != nil {
		return err
	}
	var re yaml.Node
	if err := yaml.Unmarshal(text, &re); err != nil {
		return err
	}
	lines := map[int]int{}
	mapLines(doc, &re, lines)

	dec := yaml.NewDecoder(bytes.NewReader(text))
	dec.KnownFields(true)
	err = dec.Decode(reflect.New(rv.Type().Elem()).Interface())
	var te *yaml.TypeError
	if errors.As(err, &te) {
		for i, s := range te.Errors {
			te.Errors[i] = remapLine(s, lines)
		}
	}
	return err
}

// remapLine 把一条 yaml 错误（"line 7: ..."）里的行号换算回原文；前缀对不上的条目原样保留。
func remapLine(s string, m map[int]int) string {
	rest, ok := strings.CutPrefix(s, "line ")
	if !ok {
		return s
	}
	n, msg, ok := strings.Cut(rest, ": ")
	v, err := strconv.Atoi(n)
	if !ok || err != nil {
		return s
	}
	if orig, found := m[v]; found {
		return "line " + strconv.Itoa(orig) + ": " + msg
	}
	return s
}

// mapLines 并行遍历原文树 src 与重新序列化后再解析的树 dst（结构相同），记下 dst 行号 → src 行号。
func mapLines(src, dst *yaml.Node, m map[int]int) {
	m[dst.Line] = src.Line
	for i := range dst.Content {
		if i < len(src.Content) {
			mapLines(src.Content[i], dst.Content[i], m)
		}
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
			// 没有 env tag 的嵌套结构体继续递归。指针块只在已非 nil 时递归：
			// 环境变量能覆盖文件/默认值种下的块里带 tag 的叶子，但不能把 nil 块凭空"激活"。
			var err error
			switch {
			case fv.Kind() == reflect.Struct && fv.Type() != durationType:
				err = applyEnv(fv)
			case fv.Kind() == reflect.Pointer && fv.Type().Elem().Kind() == reflect.Struct && !fv.IsNil():
				err = applyEnv(fv.Elem())
			}
			if err != nil {
				return err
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
	if fv.Kind() == reflect.Pointer {
		// 指针标量（*int / *bool …）：环境变量一旦设置就是"显式设置"，总是新分配一个指针，
		// 不穿透写 defaults 里可能被别处共享的旧目标。指向结构体的指针没有字符串形态，走下面的分支报错。
		p := reflect.New(fv.Type().Elem())
		if err := setFromString(p.Elem(), raw); err != nil {
			return err
		}
		fv.Set(p)
		return nil
	}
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
			return fmt.Errorf("unsupported slice element kind %s", fv.Type().Elem().Kind())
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
		return fmt.Errorf("unsupported kind %s", fv.Kind())
	}
	return nil
}
