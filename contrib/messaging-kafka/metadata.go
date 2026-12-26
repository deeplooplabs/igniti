package kafka

import (
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// Metadata 中 Kafka 元数据的键。
const (
	MetaTopic     = "kafka.topic"
	MetaPartition = "kafka.partition"
	MetaOffset    = "kafka.offset"
	MetaTimestamp = "kafka.timestamp"
)

// Topic 返回消息实际来自的物理 Kafka topic 名。
func Topic(msg *messaging.Message) string {
	if msg == nil || msg.Metadata == nil {
		return ""
	}
	v, _ := msg.Metadata[MetaTopic].(string)
	return v
}

// Partition 返回消息所在的分区号（与 msg.Partition 同源；无元数据返回 -1）。
func Partition(msg *messaging.Message) int32 {
	if msg == nil {
		return -1
	}
	if msg.Metadata != nil {
		if v, ok := msg.Metadata[MetaPartition].(int32); ok {
			return v
		}
	}
	return msg.Partition
}

// Offset 返回消息的 Kafka offset（不存在返回 -1）。
func Offset(msg *messaging.Message) int64 {
	if msg == nil || msg.Metadata == nil {
		return -1
	}
	v, _ := msg.Metadata[MetaOffset].(int64)
	return v
}

// Timestamp 返回消息写入 Kafka 的时间。
func Timestamp(msg *messaging.Message) time.Time {
	if msg == nil || msg.Metadata == nil {
		return time.Time{}
	}
	v, _ := msg.Metadata[MetaTimestamp].(time.Time)
	return v
}
