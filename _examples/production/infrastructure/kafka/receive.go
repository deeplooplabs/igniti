package kafka

import (
	"fmt"

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// NewReceivers 为每个带 consumer 的端点建一个 Receiver。
//
// 句柄随后交给 interfaces/consumer，由 Subscriptions 接管所有权（排空后提交位点并关闭），
// 所以这里不登记 cleanup；装配中途失败时由 Brokers.Close 兜底关闭。
func NewReceivers(bs *Brokers) (map[messaging.TopicMapping]messaging.Receiver, error) {
	receivers := make(map[messaging.TopicMapping]messaging.Receiver)
	for _, e := range bs.endpoints {
		if e.consumer == nil {
			continue // 纯生产端点
		}
		receiver, err := e.cluster.broker.NewReceiver(e.consumerConfig())
		if err != nil {
			return nil, fmt.Errorf("kafka.%s: %w", e.mapping.Logical(), err)
		}
		receivers[e.mapping] = receiver
	}
	return receivers, nil
}
