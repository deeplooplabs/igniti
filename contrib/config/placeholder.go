package config

import (
	"errors"
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// 占位符在 YAML 解析之后、按节点展开，而不是对原始字节做文本替换：
//   - 值里的 ": "、" #"、"[" 不会破坏 YAML 语法（文本替换会把密码里的 # 当注释吃掉）；
//   - 只改值、不改键，文件结构与原文完全一致，未知键检查照常按原文行号报错；
//   - 带引号的值展开后仍是字符串，裸值按展开后的文本重新判定类型（见 expandScalar）。
//
// 用法（规则详见 docs/CONFIG.md §2）：
//
//	dsn: postgres://app:${PGPASSWORD}@db:5432/app   # 未设置 → 报错
//	timeout: ${SERVER_TIMEOUT:-30s}                 # 未设置或为空串 → 默认值
//	name: "${SERVER_NAME}"                          # 带引号：一定是字符串

// expandTree 就地展开节点树里所有"值"标量中的占位符。
//   - 只展开值、不展开键：键变了结构就变了。
//   - 不跟随别名：别名指向的节点在定义处已展开过一次。
//
// lookup 为 nil 表示环境变量读取已关闭（WithoutEnv）：遇到占位符报错，而不是留成字面量。
func expandTree(n *yaml.Node, lookup func(string) (string, bool)) error {
	switch n.Kind {
	case yaml.ScalarNode:
		return expandScalar(n, lookup)
	case yaml.AliasNode:
		return nil
	case yaml.MappingNode:
		for i := 1; i < len(n.Content); i += 2 { // 偶数下标是键
			if err := expandTree(n.Content[i], lookup); err != nil {
				return err
			}
		}
		return nil
	}
	for _, c := range n.Content { // Document / Sequence
		if err := expandTree(c, lookup); err != nil {
			return err
		}
	}
	return nil
}

func expandScalar(n *yaml.Node, lookup func(string) (string, bool)) error {
	if !strings.Contains(n.Value, "$") {
		return nil
	}
	v, err := expandEnv(n.Value, lookup)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	if v == n.Value {
		return nil
	}
	n.Value = v
	if n.Style&yaml.TaggedStyle == 0 {
		// 清掉解析时判定的类型标签，让解码器按展开后的文本重新判定（裸的 ${PORT}=8080 是整数）。
		// 带引号 / 块风格的值因 Style 仍是字符串；显式标签（!!str ${X}）原样保留。
		n.Tag = ""
	}
	return nil
}

// expandEnv 展开 s 里的 ${VAR} 与 ${VAR:-默认值}：
//   - 变量未设置或为空串时取默认值；没有默认值则报错，绝不静默变成空字符串。
//   - $${ 转义为字面量 ${。
//   - 只扫一遍：替换进来的文本不会被再次展开（环境变量的值里即使有 ${...} 也原样保留）。
//
// lookup 为 nil 表示环境变量读取已关闭（WithoutEnv）：遇到占位符报错，而不是留成字面量。
func expandEnv(s string, lookup func(string) (string, bool)) (string, error) {
	var b strings.Builder
	for {
		i := strings.IndexByte(s, '$')
		if i < 0 {
			b.WriteString(s)
			return b.String(), nil
		}
		b.WriteString(s[:i])
		s = s[i:]
		switch {
		case strings.HasPrefix(s, "$${"):
			b.WriteString("${")
			s = s[3:]
		case strings.HasPrefix(s, "${"):
			body, rest, ok := cutPlaceholder(s)
			if !ok {
				return "", errors.New("${ without a matching }")
			}
			v, err := resolvePlaceholder(body, lookup)
			if err != nil {
				return "", err
			}
			b.WriteString(v)
			s = rest
		default:
			b.WriteByte('$')
			s = s[1:]
		}
	}
}

// cutPlaceholder 取出 "${" 到配对 "}" 之间的占位符正文与其后的剩余文本。
// 默认值里的花括号按配对计算：${OPTS:-{"a":1}} 的默认值是 {"a":1}。
func cutPlaceholder(s string) (body, rest string, ok bool) {
	depth := 0
	for i := 2; i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			if depth == 0 {
				return s[2:i], s[i+1:], true
			}
			depth--
		}
	}
	return "", "", false
}

func resolvePlaceholder(body string, lookup func(string) (string, bool)) (string, error) {
	if strings.Contains(body, "${") {
		return "", fmt.Errorf("nested placeholder in ${%s}", body)
	}
	name, def, hasDefault := strings.Cut(body, ":-")
	if !isEnvName(name) {
		return "", fmt.Errorf("invalid placeholder ${%s}: want ${NAME} or ${NAME:-default}", body)
	}
	if lookup == nil {
		return "", fmt.Errorf("placeholder ${%s} used but WithoutEnv() is set", name)
	}
	if v, ok := lookup(name); ok && v != "" {
		return v, nil
	}
	if hasDefault {
		return def, nil
	}
	return "", fmt.Errorf("env %s is not set (use ${%s:-default} to provide a fallback)", name, name)
}

// isEnvName 按 POSIX 可移植字符集校验环境变量名：字母或下划线开头，其后是字母、数字、下划线。
func isEnvName(s string) bool {
	for i, r := range s {
		switch {
		case r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z':
		case i > 0 && r >= '0' && r <= '9':
		default:
			return false
		}
	}
	return s != ""
}
