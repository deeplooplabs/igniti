package messaging

import "fmt"

// SendError 是一次批量发送的逐条结果：Errs 与发送时传入的消息一一对应，成功位置为 nil。
//
// 引擎不一定都提供逐条结果：整批失败时也可能只返回普通错误，调用方统计失败条数时需同时处理两种形态
// （非 *SendError 按整批失败计）。Errs 保留引擎原始错误，errors.Is / errors.As 可正常穿透。
type SendError struct {
	Errs []error
}

// Error 返回失败条数与第一条失败原因。
func (e *SendError) Error() string {
	failed := e.Failed()
	for _, err := range e.Errs {
		if err != nil {
			return fmt.Sprintf("messaging: %d of %d message(s) failed to send: %v", failed, len(e.Errs), err)
		}
	}
	return fmt.Sprintf("messaging: 0 of %d message(s) failed to send", len(e.Errs))
}

// Unwrap 返回逐条错误，供 errors.Is / errors.As 遍历。
func (e *SendError) Unwrap() []error { return e.Errs }

// Failed 返回失败的消息条数。
func (e *SendError) Failed() int {
	failed := 0
	for _, err := range e.Errs {
		if err != nil {
			failed++
		}
	}
	return failed
}
