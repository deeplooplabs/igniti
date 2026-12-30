package messaging

import "fmt"

// TopicMapping 是一个逻辑 topic 与物理 topic 的配对，可比较，可作 map key。
//
//   - 逻辑 topic（logical）：业务代码与 Publishers / Subscriptions 使用的名字；
//   - 物理 topic（physical）：驱动实际读写的 topic/stream/channel。若与逻辑名相同，显式写两遍即可。
//
// Sender / Receiver 只绑定物理 topic，不认识逻辑名；逻辑名只活在 TopicMapping、Publishers、Subscriptions、
// Message.Destination（进程内）与日志里，绝不写入线上传输字段。
type TopicMapping struct {
	logical  string
	physical string
}

// NewTopicMapping 创建 TopicMapping（固定双参数，不含隐式省略规则）。
func NewTopicMapping(logical, physical string) TopicMapping {
	return TopicMapping{logical: logical, physical: physical}
}

// Logical 返回逻辑 topic 名。
func (t TopicMapping) Logical() string { return t.logical }

// Physical 返回物理 topic 名。
func (t TopicMapping) Physical() string { return t.physical }

// String 返回日志用表示：逻辑与物理相同时只返回逻辑名，否则返回 "logical(physical)"。
func (t TopicMapping) String() string {
	if t.logical == t.physical {
		return t.logical
	}
	return t.logical + "(" + t.physical + ")"
}

func validateTopic(t TopicMapping) error {
	if t.logical == "" || t.physical == "" {
		return fmt.Errorf("messaging: topic logical and physical must not be empty (logical=%q physical=%q)", t.logical, t.physical)
	}
	return nil
}
