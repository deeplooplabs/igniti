package topicbridge

import (
	"context"
	"errors"
	"fmt"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// HandlerOption configures Handler.
type HandlerOption func(*handlerOptions)

type handlerOptions struct {
	marshaler messaging.Marshaler
}

func newHandlerOptions(opts []HandlerOption) handlerOptions {
	o := handlerOptions{marshaler: messaging.JSONMarshaler{}}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.marshaler == nil {
		o.marshaler = messaging.JSONMarshaler{}
	}
	return o
}

// WithMarshaler sets the decoder used by Handler. Default is
// messaging.JSONMarshaler; nil restores the default.
func WithMarshaler(m messaging.Marshaler) HandlerOption {
	return func(o *handlerOptions) { o.marshaler = m }
}

// Handler returns a messaging.HandlerFunc that decodes a message payload into T
// with the configured Marshaler (JSON by default) and publishes the result to
// topic. It is intended to be registered with Subscriptions.Subscribe.
//
// Decode failures and nil messages are returned as handler errors, so the
// messaging Retry, ErrorHandler, and DLQ flows apply. After a successful decode,
// the event is handed to topic.Publish and nil is returned immediately. Topic
// handler errors and panics are not visible to messaging, and when the Topic is
// busy or configured for async delivery Publish returns after enqueueing rather
// than after handlers finish. Do not rely on the messaging acknowledgement as
// proof that Topic handlers completed; keep at-least-once work in the messaging
// handler itself and treat this bridge as a process-local notification.
//
// The message context is passed through to topic.Publish unchanged. Message
// headers, key, and destination are not copied into T; decode those fields
// explicitly in the handler if the event type needs them.
func Handler[T any](topic *igniti.Topic[T], opts ...HandlerOption) (messaging.HandlerFunc, error) {
	if topic == nil {
		return nil, errors.New("topicbridge: Handler requires a non-nil Topic")
	}
	o := newHandlerOptions(opts)
	kind := topic.Kind()

	return func(ctx context.Context, msg *messaging.Message) error {
		if msg == nil {
			return fmt.Errorf("topicbridge: message must not be nil (topic %q)", kind)
		}
		var event T
		if err := o.marshaler.Unmarshal(msg.Payload, &event); err != nil {
			return fmt.Errorf("topicbridge: decode message for topic %q: %w", kind, err)
		}
		topic.Publish(ctx, event)
		return nil
	}, nil
}
