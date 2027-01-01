package start

import (
	"fmt"
	"reflect"
	"strings"
)

// maxSectionDepth 是按类型查找配置段时的深度上限。配置是树，深到这里还没找完的只可能是指针成环。
const maxSectionDepth = 32

// findSection 在配置 root 里按类型找配置段：类型恰好等于 t 的那一个字段。start.Config 段与各 starter
// 的 Config 段共用这一条规则。
//
//   - 字段的类型等于 t，或者是指向 t 的非 nil 指针；root 自己的类型就是 t 时，root 即所求。
//   - 沿结构体字段递归查找，包括未导出类型的内嵌结构体（yaml:",inline" 的常见写法）。未导出的具名
//     字段不进去：配置解码不进那里，值也取不出来。
//   - 不进 map 与切片：里面同类型的值不止一个，对应不上"一个 starter 一段"。
//
// 必须恰好一处。found 为 false 表示一处都没有——怎么提示由调用方决定（start.Config 段与 starter 的段
// 说法不同）。多于一处、只出现在 map 或切片里、root 不是结构体，都返回带字段路径的错误。
func findSection(root reflect.Value, t reflect.Type) (section reflect.Value, found bool, err error) {
	root, err = structValue(root)
	if err != nil {
		return reflect.Value{}, false, err
	}
	if root.Type() == t {
		return root, true, nil
	}
	var paths, inLists []string
	walkSections(root, "", 0, t, &section, &paths, &inLists)
	switch {
	case len(paths) == 1:
		return section, true, nil
	case len(paths) > 1:
		return reflect.Value{}, false, fmt.Errorf("found %d sections of type %s (%s); exactly one is allowed", len(paths), t, strings.Join(paths, ", "))
	case len(inLists) > 0:
		return reflect.Value{}, false, fmt.Errorf("type %s appears only inside a map or slice (%s); declare one field of that type instead", t, strings.Join(inLists, ", "))
	}
	return reflect.Value{}, false, nil
}

// structValue 把"结构体，或指向结构体的指针"归一成结构体值。
func structValue(v reflect.Value) (reflect.Value, error) {
	switch {
	case !v.IsValid():
		return v, fmt.Errorf("cfg is nil")
	case v.Kind() == reflect.Pointer:
		if v.IsNil() {
			return v, fmt.Errorf("cfg is a nil pointer")
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return v, fmt.Errorf("cfg must be a struct or a pointer to a struct, got %s", v.Type())
	}
	return v, nil
}

// walkSections 深度优先遍历可导出的结构体字段，把类型等于 t 的字段记进 found / paths，
// 只出现在 map 或切片里的记进 inLists（给"找不到"补一句更准的原因）。
func walkSections(v reflect.Value, path string, depth int, t reflect.Type, found *reflect.Value, paths, inLists *[]string) {
	if depth > maxSectionDepth {
		return
	}
	rt := v.Type()
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		if !f.IsExported() && !f.Anonymous {
			continue
		}
		fv := v.Field(i)
		p := f.Name
		if path != "" {
			p = path + "." + f.Name
		}
		switch {
		case fv.Type() == t:
			*found, *paths = fv, append(*paths, p)
		case fv.Kind() == reflect.Pointer && !fv.IsNil() && fv.Type().Elem() == t:
			*found, *paths = fv.Elem(), append(*paths, p)
		case fv.Kind() == reflect.Struct:
			walkSections(fv, p, depth+1, t, found, paths, inLists)
		case fv.Kind() == reflect.Pointer && !fv.IsNil() && fv.Type().Elem().Kind() == reflect.Struct:
			walkSections(fv.Elem(), p, depth+1, t, found, paths, inLists)
		case listElem(fv.Type()) == t:
			*inLists = append(*inLists, p)
		}
	}
}

// listElem 返回 map / 切片 / 数组类型的元素类型，其余类型返回 nil。
func listElem(t reflect.Type) reflect.Type {
	switch t.Kind() {
	case reflect.Map, reflect.Slice, reflect.Array:
		return t.Elem()
	}
	return nil
}
