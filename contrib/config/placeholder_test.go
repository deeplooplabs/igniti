package config

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func fakeLookup(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
}

func TestExpandEnv(t *testing.T) {
	env := map[string]string{
		"SET":      "value",
		"EMPTY":    "",
		"NUM":      "8080",
		"INDIRECT": "${NUM}", // 环境变量的值里带占位符：替换进来后不得再次展开
	}
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"空串", "", ""},
		{"无占位符", "plain text", "plain text"},
		{"单独的 $ 不是占位符", "$5 and $HOME", "$5 and $HOME"},
		{"基础", "${SET}", "value"},
		{"值内组合", "postgres://app:${SET}@db/app", "postgres://app:value@db/app"},
		{"多个占位符", "${SET}-${NUM}", "value-8080"},
		{"替换进来的文本不二次展开", "${INDIRECT}", "${NUM}"},
		{"默认值：未设置时取默认", "${MISSING:-30s}", "30s"},
		{"默认值：空串也算未设置", "${EMPTY:-30s}", "30s"},
		{"默认值：已设置时取变量", "${SET:-30s}", "value"},
		{"默认值可以为空", "${MISSING:-}", ""},
		{"默认值里的花括号按配对计算", "${MISSING:-{x}{y}}", "{x}{y}"},
		{"转义", "$${SET}", "${SET}"},
		{"转义只吃掉一个 $，后面的占位符照常展开", "$${SET} ${NUM}", "${SET} 8080"},
		{"未跟 { 的 $$ 保持原样", "$$HOME", "$$HOME"},
	}
	for _, tc := range cases {
		got, err := expandEnv(tc.in, fakeLookup(env))
		if err != nil {
			t.Errorf("%s: expandEnv(%q) = %v", tc.name, tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s: expandEnv(%q) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}
}

func TestExpandEnv_Errors(t *testing.T) {
	env := map[string]string{"SET": "value", "EMPTY": ""}
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"未设置且无默认值", "${MISSING}", "env MISSING is not set (use ${MISSING:-default} to provide a fallback)"},
		{"空串且无默认值", "${EMPTY}", "env EMPTY is not set"},
		{"未闭合", "${SET", "${ without a matching }"},
		{"嵌套", "${A:-${SET}}", "nested placeholder in ${A:-${SET}}"},
		{"空名", "${}", "invalid placeholder ${}"},
		{"名字不能带连字符", "${a-b}", "invalid placeholder ${a-b}"},
		{"名字不能数字开头", "${1A}", "invalid placeholder ${1A}"},
		{"不支持 :? 语法", "${SET:?err}", "invalid placeholder ${SET:?err}"},
		{"不支持不带 - 的默认值语法", "${SET:8080}", "invalid placeholder ${SET:8080}"},
		{"WithoutEnv 时占位符报错", "${SET}", "placeholder ${SET} used but WithoutEnv() is set"},
	}
	for _, tc := range cases {
		lookup := fakeLookup(env)
		if strings.Contains(tc.name, "WithoutEnv") {
			lookup = nil
		}
		got, err := expandEnv(tc.in, lookup)
		if err == nil {
			t.Errorf("%s: expandEnv(%q) = %q, want error", tc.name, tc.in, got)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: expandEnv(%q) err = %q, want contains %q", tc.name, tc.in, err, tc.want)
		}
	}
}

// lookup 为 nil（WithoutEnv）时只有占位符报错：转义与普通文本不受影响。
func TestExpandEnv_NoLookupStillEscapes(t *testing.T) {
	got, err := expandEnv("literal $${SET}, plain $5", nil)
	if err != nil {
		t.Fatalf("expandEnv() = %v, want nil", err)
	}
	if got != "literal ${SET}, plain $5" {
		t.Errorf("expandEnv() = %q", got)
	}
}

// 树级规则：只展开值不展开键；别名指向的节点只在定义处展开一次；裸值清掉类型标签、带引号的值仍是字符串。
func TestExpandTree_ValuesOnlyOnce(t *testing.T) {
	src := strings.Join([]string{
		`"${SET}": key-not-expanded`,
		`base: &b`,
		`  name: ${SET}`,
		`  quoted: "${NUM}"`,
		`copy: *b`,
		`list:`,
		`  - ${NUM}`, // 块式序列里的裸值：按展开后的文本判定类型
		`  - plain`,
	}, "\n")
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(src), &doc); err != nil {
		t.Fatalf("Unmarshal() = %v", err)
	}
	if err := expandTree(&doc, fakeLookup(map[string]string{"SET": "value", "NUM": "8080"})); err != nil {
		t.Fatalf("expandTree() = %v", err)
	}
	root := doc.Content[0]

	var find func(n *yaml.Node, key string) *yaml.Node
	find = func(n *yaml.Node, key string) *yaml.Node {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				if n.Content[i].Value == key {
					return n.Content[i+1]
				}
			}
		}
		for _, c := range n.Content {
			if v := find(c, key); v != nil {
				return v
			}
		}
		return nil
	}

	if k := root.Content[0]; k.Value != "${SET}" {
		t.Errorf("键不应展开，实际 %q", k.Value)
	}
	base, copyNode := find(root, "base"), find(root, "copy")
	if copyNode.Kind != yaml.AliasNode || copyNode.Alias != base {
		t.Fatal("别名应仍指向 base 节点（否则 merge/alias 语义被破坏）")
	}
	if n := find(base, "name"); n.Value != "value" || n.Tag != "" {
		t.Errorf("裸值应清掉类型标签让解码器重新判定：Value=%q Tag=%q", n.Value, n.Tag)
	}
	if n := find(base, "quoted"); n.Value != "8080" || n.Style&yaml.DoubleQuotedStyle == 0 {
		t.Errorf("带引号的值应保持引号风格：Value=%q Style=%d", n.Value, n.Style)
	}

	var out struct {
		Key  string `yaml:"${SET}"`
		Base struct {
			Name   string `yaml:"name"`
			Quoted string `yaml:"quoted"`
		} `yaml:"base"`
		Copy struct {
			Name string `yaml:"name"`
		} `yaml:"copy"`
		List []any `yaml:"list"`
	}
	if err := doc.Decode(&out); err != nil {
		t.Fatalf("Decode() = %v", err)
	}
	if out.Key != "key-not-expanded" || out.Base.Name != "value" || out.Base.Quoted != "8080" || out.Copy.Name != "value" {
		t.Errorf("解码结果不符：%+v", out)
	}
	if len(out.List) != 2 || out.List[0] != 8080 || out.List[1] != "plain" {
		t.Errorf("裸值 ${NUM} 应解成整数 8080、普通元素保持字符串，实际 %v", out.List)
	}
}
