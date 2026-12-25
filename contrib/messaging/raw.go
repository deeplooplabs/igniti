package messaging

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// 框架自有的 wire header 常量（不兼容、不使用任何第三方历史头如 _watermill_message_uuid）。
const (
	// HeaderID 承载消息唯一 ID。
	HeaderID = "x-ignite-id"
	// HeaderLogicalTopic 记录原始逻辑 topic（便于物理映射后排查与跨语言追踪）。
	HeaderLogicalTopic = "x-ignite-topic"
)

// RawEvent 是未序列化的线上字节信封：Bus 底层传输与 Driver 收发的最小单元。
type RawEvent struct {
	ID        string
	Topic     string // 对 Driver 而言是物理 topic；在 Subscribe 的 handler/middleware 里呈现为逻辑 topic
	Key       string
	Headers   map[string]string
	Payload   []byte
	Timestamp time.Time
}

// Clone 返回深拷贝（Headers 与 Payload 独立复制），handler 之间互不污染。
func (r *RawEvent) Clone() *RawEvent {
	if r == nil {
		return nil
	}
	c := *r
	if r.Headers != nil {
		c.Headers = make(map[string]string, len(r.Headers))
		for k, v := range r.Headers {
			c.Headers[k] = v
		}
	}
	if r.Payload != nil {
		c.Payload = append([]byte(nil), r.Payload...)
	}
	return &c
}

// Header 返回指定 header 的值。
func (r *RawEvent) Header(key string) string {
	if r == nil || r.Headers == nil {
		return ""
	}
	return r.Headers[key]
}

// newID 用标准库 crypto/rand 生成 UUID v4 字符串（零外部依赖）。
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand 在现代系统上不会失败；极端兜底用时间戳十六进制
		return fmt.Sprintf("fallback-%d", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	dst := make([]byte, 36)
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst)
}

// Marshaler 负责业务值与字节之间的编解码。
type Marshaler interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// JSONMarshaler 使用标准库 encoding/json 编解码（默认）。
type JSONMarshaler struct{}

func (JSONMarshaler) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (JSONMarshaler) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

// BytesMarshaler 不做结构编码：Marshal 接受 []byte 或 string，Unmarshal 输出 []byte 或 string。
type BytesMarshaler struct{}

func (BytesMarshaler) Marshal(v any) ([]byte, error) {
	switch x := v.(type) {
	case []byte:
		return append([]byte(nil), x...), nil
	case string:
		return []byte(x), nil
	default:
		return nil, fmt.Errorf("messaging: BytesMarshaler expects []byte or string, got %T", v)
	}
}

func (BytesMarshaler) Unmarshal(data []byte, v any) error {
	switch p := v.(type) {
	case *[]byte:
		*p = append([]byte(nil), data...)
		return nil
	case *string:
		*p = string(data)
		return nil
	default:
		return errors.New("messaging: BytesMarshaler target must be *[]byte or *string")
	}
}
