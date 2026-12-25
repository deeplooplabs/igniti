package messaging

import (
	"encoding/json"
	"fmt"
)

const (
	// ContentTypeJSON 是 JSON 消息体的媒体类型。
	ContentTypeJSON = "application/json"
	// ContentTypeOctetStream 是原始字节的媒体类型。
	ContentTypeOctetStream = "application/octet-stream"
)

// Marshaler 负责业务对象与消息字节流之间的编解码。
// 默认实现为 JSONMarshaler（Manager 级），单个 topic 可用 WithTopicMarshaler 或 HandleTyped 指定别的实现。
type Marshaler interface {
	// ContentType 返回该 Marshaler 产生的媒体类型。
	ContentType() string
	// Marshal 把业务对象编码为消息体。
	Marshal(v any) ([]byte, error)
	// Unmarshal 把消息体解码到 dst（必须是指针）。
	Unmarshal(data []byte, dst any) error
}

// JSONMarshaler 使用标准库 encoding/json 编解码。
type JSONMarshaler struct{}

// ContentType 返回 application/json。
func (JSONMarshaler) ContentType() string { return ContentTypeJSON }

// Marshal 编码 JSON。
func (JSONMarshaler) Marshal(v any) ([]byte, error) { return json.Marshal(v) }

// Unmarshal 解码 JSON。
func (JSONMarshaler) Unmarshal(data []byte, dst any) error { return json.Unmarshal(data, dst) }

// RawMarshaler 原样传递字节，不做结构编码：Marshal 接受 []byte 与 string，Unmarshal 支持 *[]byte 与 *string。
type RawMarshaler struct{}

// ContentType 返回 application/octet-stream。
func (RawMarshaler) ContentType() string { return ContentTypeOctetStream }

// Marshal 把 []byte 或 string 转为字节载荷。
func (RawMarshaler) Marshal(v any) ([]byte, error) {
	switch p := v.(type) {
	case []byte:
		return p, nil
	case string:
		return []byte(p), nil
	default:
		return nil, fmt.Errorf("messaging: raw marshaler cannot marshal %T", v)
	}
}

// Unmarshal 把消息体写入 *[]byte（独立拷贝，不与原切片共享底层数组）或 *string。
func (RawMarshaler) Unmarshal(data []byte, dst any) error {
	switch p := dst.(type) {
	case *[]byte:
		*p = append([]byte(nil), data...)
		return nil
	case *string:
		*p = string(data)
		return nil
	default:
		return fmt.Errorf("messaging: raw marshaler cannot unmarshal into %T", dst)
	}
}

func marshalPayload(m Marshaler, v any) ([]byte, error) {
	if m == nil {
		m = JSONMarshaler{}
	}
	data, err := m.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("messaging: marshal payload: %w", err)
	}
	return data, nil
}

func unmarshalPayload(m Marshaler, data []byte, dst any) error {
	if m == nil {
		m = JSONMarshaler{}
	}
	if err := m.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("messaging: unmarshal payload: %w", err)
	}
	return nil
}

var (
	_ Marshaler = JSONMarshaler{}
	_ Marshaler = RawMarshaler{}
)
