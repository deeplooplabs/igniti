package rest

import (
	"errors"
	"net/http"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/contrib/web"
)

// orderResponse 是 API 返回的订单视图。
type orderResponse struct {
	ID        string       `json:"id"`
	Amount    int64        `json:"amount"`
	Status    order.Status `json:"status"`
	CreatedAt time.Time    `json:"created_at"`
}

// createRequest 是 POST /orders 的请求体。
type createRequest struct {
	Amount int64 `json:"amount"`
}

// createOrder：下单 → 201。订单与 order.created 事件同一事务落库，
// 事件由 outbox relay 异步发布，请求不阻塞在 Kafka 上。
func createOrder(orders *orderapp.Service) web.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		var req createRequest
		if err := web.Decode(r, &req); err != nil {
			return err // 已经是 400 / 413 的 Problem
		}
		o, err := orders.CreateOrder(r.Context(), req.Amount)
		if err != nil {
			return err
		}
		return web.JSON(w, http.StatusCreated, newOrderResponse(o))
	}
}

// getOrder 按 ID 读取订单。
func getOrder(orders *orderapp.Service) web.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		o, err := orders.GetOrder(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		return web.JSON(w, http.StatusOK, newOrderResponse(o))
	}
}

func newOrderResponse(o *order.Order) orderResponse {
	return orderResponse{ID: o.ID(), Amount: o.Amount(), Status: o.Status(), CreatedAt: o.CreatedAt()}
}

// problem 把 handler 返回的错误映射成 HTTP Problem：已经是 Problem 的原样使用，
// 领域错误按语义映射，其余交给 web.DefaultErrorMapper（500，不泄漏细节）。
func problem(err error) *web.Problem {
	switch {
	case errors.Is(err, order.ErrInvalidAmount):
		return web.Errorf(http.StatusUnprocessableEntity, "amount must be positive")
	case errors.Is(err, order.ErrNotFound):
		return web.Errorf(http.StatusNotFound, "order not found")
	}
	return web.DefaultErrorMapper(err)
}
