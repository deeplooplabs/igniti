package topicbridge_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

type orderEvent struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"`
}

type captureSender struct {
	mu        sync.Mutex
	messages  []*messaging.Message
	sendCalls int
	sendErr   error
}

func (s *captureSender) Send(_ context.Context, msgs ...*messaging.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendCalls++
	if s.sendErr != nil {
		return s.sendErr
	}
	for _, m := range msgs {
		s.messages = append(s.messages, m.Clone())
	}
	return nil
}

func (s *captureSender) Close(context.Context) error { return nil }

func (s *captureSender) snapshot() []*messaging.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*messaging.Message(nil), s.messages...)
}

func (s *captureSender) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sendCalls
}

func newPublisher(t *testing.T, sender messaging.Sender, opts ...messaging.PublishersOption) (*messaging.Publishers, *messaging.Publisher) {
	t.Helper()
	tm := messaging.NewTopicMapping("orders.created", "orders-v1")
	pubs, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{tm: sender}, opts...)
	if err != nil {
		t.Fatalf("NewPublishers() error = %v", err)
	}
	t.Cleanup(func() { _ = pubs.Close(context.Background()) })
	pub, ok := pubs.Get(tm.Logical())
	if !ok {
		t.Fatalf("Publisher %q not found", tm.Logical())
	}
	return pubs, pub
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
