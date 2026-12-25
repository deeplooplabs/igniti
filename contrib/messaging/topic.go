package messaging

import "fmt"

// Topic 是一个逻辑 topic 与物理 topic 的配对，可比较，可作 map key。
//
//   - 逻辑 topic（logical）：业务代码与 Manager 注册表使用的名字；
//   - 物理 topic（physical）：引擎实际读写的 topic/stream/channel。
//
// Sender / Receiver 只绑定物理 topic，不认识逻辑名；逻辑名只活在 Topic、Manager、
// Message.Destination（进程内）与日志里，绝不写入线上传输字段。
type Topic struct {
	logical  string
	physical string
}

// NewTopic 创建 Topic；physical 省略时等于 logical。显式传空字符串 physical 属于非法配置，
// 由 Manager 构造时校验报 ErrInvalidTopic（不静默回退）。
func NewTopic(logical string, physical ...string) Topic {
	p := logical
	if len(physical) > 0 {
		p = physical[0]
	}
	return Topic{logical: logical, physical: p}
}

// Logical 返回逻辑 topic 名。
func (t Topic) Logical() string { return t.logical }

// Physical 返回物理 topic 名。
func (t Topic) Physical() string { return t.physical }

// IsZero 报告 Topic 是否为零值。
func (t Topic) IsZero() bool { return t.logical == "" && t.physical == "" }

// String 返回日志用表示：逻辑与物理相同时只返回逻辑名，否则返回 "logical(physical)"。
func (t Topic) String() string {
	if t.logical == t.physical {
		return t.logical
	}
	return t.logical + "(" + t.physical + ")"
}

func validateTopic(t Topic) error {
	if t.logical == "" || t.physical == "" {
		return fmt.Errorf("%w: logical and physical topic must not be empty (logical=%q physical=%q)",
			ErrInvalidTopic, t.logical, t.physical)
	}
	return nil
}
