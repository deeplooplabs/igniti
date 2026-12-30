package topicbridge

import (
	"context"
	"errors"
	"log/slog"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// ForwardOption configures Forward.
type ForwardOption func(*forwardOptions)

type forwardOptions struct {
	logger         *slog.Logger
	messageOptions func(ctx context.Context, event any) []messaging.MessageOption
	onPublishError func(ctx context.Context, event any, err error)
}

func newForwardOptions(opts []ForwardOption) forwardOptions {
	o := forwardOptions{logger: slog.Default()}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}
	return o
}

// WithLogger sets the logger used by Forward's default publish-error reporting.
// nil restores slog.Default(). It never calls slog.SetDefault.
func WithLogger(l *slog.Logger) ForwardOption {
	return func(o *forwardOptions) { o.logger = l }
}

// WithMessageOptions installs a per-event mapper for messaging.MessageOption
// values such as messaging.WithKey and messaging.WithHeader. The dynamic type
// of event is T from Forward. No options are added by default, so the bridge
// never injects keys, headers, or content-type values on its own. nil clears
// the mapper.
func WithMessageOptions(fn func(ctx context.Context, event any) []messaging.MessageOption) ForwardOption {
	return func(o *forwardOptions) { o.messageOptions = fn }
}

// WithPublishError installs the callback invoked when encoding or publishing an
// event fails, including when the Publisher is already closed. The dynamic type
// of event is T from Forward. When set, it replaces the default error log; nil
// restores the default. The callback runs on the Topic delivery path and should
// not block for long.
func WithPublishError(fn func(ctx context.Context, event any, err error)) ForwardOption {
	return func(o *forwardOptions) { o.onPublishError = fn }
}

// Forward subscribes to topic and forwards each event through pub using
// pub.MarshalAndPublish, so the Publisher's encoder and publish middleware apply.
//
// Call Forward during assembly, before igniti.Run starts. Each event on topic is
// forwarded in the Topic's FIFO delivery order. Forward does not queue, retry,
// or wait beyond the synchronous publish call; publish failures are reported
// through WithPublishError or logged, never returned to the Topic producer.
// The Publisher must remain open while events may arrive; events forwarded to a
// closed Publisher fail with messaging.ErrClosed.
//
// Forward returns an error only for nil arguments. Subscription registration is
// otherwise silent, matching Topic.Subscribe: subscribing after the Emitter has
// been sealed does nothing.
func Forward[T any](topic *igniti.Topic[T], pub *messaging.Publisher, opts ...ForwardOption) error {
	if topic == nil {
		return errors.New("topicbridge: Forward requires a non-nil Topic")
	}
	if pub == nil {
		return errors.New("topicbridge: Forward requires a non-nil Publisher")
	}
	o := newForwardOptions(opts)
	kind := topic.Kind()
	destination := pub.Topic().Logical()

	topic.Subscribe(func(ctx context.Context, event T) {
		var msgOpts []messaging.MessageOption
		if o.messageOptions != nil {
			msgOpts = o.messageOptions(ctx, event)
		}
		if err := pub.MarshalAndPublish(ctx, event, msgOpts...); err != nil {
			if o.onPublishError != nil {
				o.onPublishError(ctx, event, err)
				return
			}
			o.logger.ErrorContext(ctx, "topicbridge: forward event failed",
				slog.String("topic", kind),
				slog.String("destination", destination),
				slog.Any("error", err))
		}
	})
	return nil
}
