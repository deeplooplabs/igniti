// Package log 提供 slog 日志接线件：显式 Config 构造 handler、静态/动态级别解析、
// 输出端 Flushable 适配与结构化 Closer（满足 igniti.Closer），以及请求级日志属性
// 的上下文传播（WithAttrs / AttrsFrom / NewAttrsHandler）。
//
// 边界（与 igniti 核心一致）：
//   - 不 import 核心 igniti，零第三方依赖，仅标准库。包名为 log，import 时建议起别名：
//     ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"。
//   - 不读环境变量、不读 os.Args、不读配置文件：所有输入由调用方通过 Config 显式传入；
//     不调用 slog.SetDefault，不提供 logger-in-ctx（logger 是应用级单例，走构造参数/依赖注入）。
//     请求级 []slog.Attr 仍走 context（ctx 只放 request-scoped 数据）。
//   - 不做 Multi / Redact / Buffered / Sample：需要多路输出、脱敏、缓冲或采样时，
//     自行组合 slog.Handler 或用成熟 handler，本包只负责接线与适配。
//   - NewHandler 不自动包 NewAttrsHandler：需要 ctx 请求级属性注入时显式包一层，
//     避免重复包装导致属性重复注入。
//
// 典型接线：
//
//	h, flush, err := ignitilog.NewHandler(ignitilog.StdlibJSON, ignitilog.Config{
//		Level:  "info",
//		Writer: os.Stderr,
//	})
//	if err != nil {
//		return err
//	}
//	logger := slog.New(ignitilog.NewAttrsHandler(h))
//	// 关停时刷出（或交给框架：igniti.WithClosers(ignitilog.Closer{F: flush})）
//	defer func() { _ = ignitilog.Closer{F: flush}.Close(context.Background()) }()
package log

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// Config 是日志 handler 的显式配置（零隐式环境读取）。
//
// 归一化规则（NewHandler 与 StdlibJSON / StdlibText 共用）：
//   - Writer 为 nil 时默认 os.Stderr；
//   - Level 非空时按 ParseLevel 解析，并写入 LevelVar（调用方提供则写入该 LevelVar，否则新建）；
//   - Level 为空且未提供 LevelVar 时，新建 info 级别的 LevelVar；
//   - Level 为空且提供了 LevelVar 时，保留该 LevelVar 的当前级别（不覆盖运行时设置）；
//   - 归一化后传给 build 的 Config：Writer、LevelVar 均非 nil；Level 保留调用方原值。
type Config struct {
	// Level 是静态级别名：debug / info / warn / warning / error（大小写不敏感，忽略首尾空白）。
	// 空字符串表示未指定。非空时作为初始级别写入 LevelVar。
	Level string

	// LevelVar 是可选的动态级别来源（例如与 contrib/builtin/debug 的 /loglevel 共享）。
	// 为 nil 时按 Level 新建；归一化后必非 nil，并作为 slog.HandlerOptions.Level。
	LevelVar *slog.LevelVar

	// Writer 是日志输出目标。为 nil 时默认 os.Stderr；归一化后必非 nil。
	Writer io.Writer

	// AddSource 是否在日志记录中附带源码位置（slog.HandlerOptions.AddSource）。
	AddSource bool
}

// ParseLevel 解析日志级别名：debug / info / warn / warning / error，
// 大小写不敏感且忽略首尾空白。空字符串与未知名称返回错误（不会静默回退到 info）。
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return slog.LevelInfo, fmt.Errorf("log: unrecognized level %q", s)
}

// resolveConfig 归一化 Config（见 Config 文档）。返回副本，不修改调用方字段。
func resolveConfig(cfg Config) (Config, error) {
	if cfg.Writer == nil {
		cfg.Writer = os.Stderr
	}
	if cfg.Level != "" {
		lvl, err := ParseLevel(cfg.Level)
		if err != nil {
			return Config{}, err
		}
		if cfg.LevelVar == nil {
			cfg.LevelVar = new(slog.LevelVar)
		}
		cfg.LevelVar.Set(lvl)
	} else if cfg.LevelVar == nil {
		lv := new(slog.LevelVar)
		lv.Set(slog.LevelInfo)
		cfg.LevelVar = lv
	}
	return cfg, nil
}

// NewHandler 归一化 cfg 后调用 build 构造 slog.Handler，并返回该 handler 与
// 与之配套的非 nil Flushable（用于关停时刷出）。
//
// build 也可以直接传 StdlibJSON 或 StdlibText，或任何签名匹配的自定义构造器
// （第三方日志库适配器放进 build，保持本包零第三方依赖）。
//
// 返回的 Flushable 选取顺序：
//  1. build 返回的 handler 自身实现 Flush() error；
//  2. cfg.Writer（归一化后）实现 Flush() error（如 *bufio.Writer）；
//  3. cfg.Writer 实现 Sync() error（如自定义 sink；*os.File 只在它是普通文件时真正 fsync——
//     管道 / 终端 / 设备上 fsync 必然失败且无物可刷，视为成功，容器里的 os.Stderr 就是管道）；
//  4. cfg.Writer 实现无返回值的 Flush()；
//  5. 以上都没有时为 no-op（Flush 返回 nil），保证返回值恒非 nil。
//
// 失败（build 为 nil、级别非法、build 返回 error 或 nil handler）时返回 (nil, nil, err)。
// 本函数不调用 slog.SetDefault，也不自动包装 NewAttrsHandler。
func NewHandler(build func(Config) (slog.Handler, error), cfg Config) (slog.Handler, Flushable, error) {
	if build == nil {
		return nil, nil, errors.New("log: nil handler builder")
	}
	resolved, err := resolveConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	h, err := build(resolved)
	if err != nil {
		return nil, nil, fmt.Errorf("log: build handler: %w", err)
	}
	if h == nil {
		return nil, nil, errors.New("log: handler builder returned nil handler")
	}
	return h, newFlushable(h, resolved.Writer), nil
}

// StdlibJSON 按 Config 构造标准库 JSON slog.Handler（*slog.JSONHandler），
// 签名匹配 NewHandler 的 build 参数，可直接传入 NewHandler，也可独立调用。
// 归一化规则见 Config；Level 非法时返回 error。
func StdlibJSON(cfg Config) (slog.Handler, error) {
	resolved, err := resolveConfig(cfg)
	if err != nil {
		return nil, err
	}
	return slog.NewJSONHandler(resolved.Writer, &slog.HandlerOptions{
		Level:     resolved.LevelVar,
		AddSource: resolved.AddSource,
	}), nil
}

// StdlibText 按 Config 构造标准库文本 slog.Handler（*slog.TextHandler），
// 签名匹配 NewHandler 的 build 参数，可直接传入 NewHandler，也可独立调用。
// 归一化规则见 Config；Level 非法时返回 error。
func StdlibText(cfg Config) (slog.Handler, error) {
	resolved, err := resolveConfig(cfg)
	if err != nil {
		return nil, err
	}
	return slog.NewTextHandler(resolved.Writer, &slog.HandlerOptions{
		Level:     resolved.LevelVar,
		AddSource: resolved.AddSource,
	}), nil
}
