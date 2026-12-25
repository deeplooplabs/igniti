package messaging

import (
	"context"
	"log/slog"
	"time"
)

// Retry 在 handler 失败（含 panic 被内建捕获后）时进行有限次重试，适合数据库抖动、下游超时等瞬时错误。
//
//   - maxAttempts 是总尝试次数（含首次），<= 1 表示只执行一次不重试（不静默改成其他次数）；
//   - delay 是每次重试前的固定等待，<= 0 表示不等待立即重试（与 time.Sleep 的边界语义一致）；
//   - 等待期间 ctx 被取消立即中止重试并返回 ctx 错误。
//
// 注意：Retry 是进程内重跑同一条消息的 handler，要求 handler 具备幂等性。若需"失败后转死信或跳过"，
// 请用 WithErrorHandler 或 DLQErrorHandler，而不是无限重试。
func Retry(maxAttempts int, delay time.Duration) SubscribeMiddleware {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, msg *Message) error {
			var err error
			for attempt := 1; ; attempt++ {
				err = next(ctx, msg)
				if err == nil || attempt >= maxAttempts {
					return err
				}
				if sleepErr := sleepCtx(ctx, delay); sleepErr != nil {
					return sleepErr
				}
			}
		}
	}
}

// Logging 记录每条消息的处理日志：成功在 Debug 级别，失败在 Error 级别。
// logger 为 nil 时中间件是纯粹的透传（不读取 slog.Default()，不引入全局日志暗管）。
func Logging(logger *slog.Logger) SubscribeMiddleware {
	return func(next HandlerFunc) HandlerFunc {
		if logger == nil {
			return next
		}
		return func(ctx context.Context, msg *Message) error {
			start := time.Now()
			if logger.Enabled(ctx, slog.LevelDebug) {
				logger.DebugContext(ctx, "messaging: handling message",
					slog.String("destination", msg.Destination),
					slog.String("key", msg.Key))
			}
			err := next(ctx, msg)
			if err != nil {
				logger.ErrorContext(ctx, "messaging: message handler failed",
					slog.String("destination", msg.Destination),
					slog.String("key", msg.Key),
					slog.Duration("elapsed", time.Since(start)),
					slog.Any("error", err))
			} else if logger.Enabled(ctx, slog.LevelDebug) {
				logger.DebugContext(ctx, "messaging: message handled",
					slog.String("destination", msg.Destination),
					slog.String("key", msg.Key),
					slog.Duration("elapsed", time.Since(start)))
			}
			return err
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
