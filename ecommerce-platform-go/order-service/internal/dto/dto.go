package dto

import (
	"time"

	"github.com/ecommerce/order-service/internal/model"
	"github.com/shopspring/decimal"
)

func init() {
	// Prices and amounts must always serialize as JSON numbers (e.g. 59.90), never quoted strings.
	decimal.MarshalJSONWithoutQuotes = true
}

// ErrorResponse matches the platform-wide error envelope (docs/go-port-contracts.md Section 1.2).
// Only fieldErrors omits when null/empty.
type ErrorResponse struct {
	Timestamp   string            `json:"timestamp"`
	Status      int               `json:"status"`
	Error       string            `json:"error"`
	Message     string            `json:"message"`
	Path        string            `json:"path"`
	FieldErrors map[string]string `json:"fieldErrors,omitempty"`
}

func NewErrorResponse(status int, errLabel, message, path string) ErrorResponse {
	return ErrorResponse{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Status:    status,
		Error:     errLabel,
		Message:   message,
		Path:      path,
	}
}

func NewValidationErrorResponse(message, path string, fieldErrors map[string]string) ErrorResponse {
	return ErrorResponse{
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Status:      400,
		Error:       "Bad Request",
		Message:     message,
		Path:        path,
		FieldErrors: fieldErrors,
	}
}

// PlaceOrderLine is a single line item in POST /api/orders.
type PlaceOrderLine struct {
	ProductKey string `json:"productKey"`
	Quantity   int    `json:"quantity"`
}

// PlaceOrderRequest is the request body for POST /api/orders.
type PlaceOrderRequest struct {
	Lines []PlaceOrderLine `json:"lines"`
}

// OrderItemResponse serializes every nullable field explicitly as null (no omitempty).
type OrderItemResponse struct {
	LineNo        int             `json:"lineNo"`
	ProductKey    string          `json:"productKey"`
	SellerKey     *string         `json:"sellerKey"`
	Quantity      int             `json:"quantity"`
	UnitPrice     decimal.Decimal `json:"unitPrice"`
	FreightAmount decimal.Decimal `json:"freightAmount"`
	LineTotal     decimal.Decimal `json:"lineTotal"`
}

// OrderResponse serializes every nullable field explicitly as null (no omitempty).
type OrderResponse struct {
	ID                  int64               `json:"id"`
	OrderKey            string              `json:"orderKey"`
	CustomerKey         *string             `json:"customerKey"`
	UserID              *int64              `json:"userId"`
	Status              string              `json:"status"`
	FailureReason       *string             `json:"failureReason"`
	TotalAmount         decimal.Decimal     `json:"totalAmount"`
	PurchasedAt         *string             `json:"purchasedAt"`
	EstimatedDeliveryAt *string             `json:"estimatedDeliveryAt"`
	DeliveredCustomerAt *string             `json:"deliveredCustomerAt"`
	Items               []OrderItemResponse `json:"items"`
}

// PageResponse matches Spring's paged wrapper contract.
type PageResponse[T any] struct {
	Content       []T   `json:"content"`
	Page          int   `json:"page"`
	Size          int   `json:"size"`
	TotalElements int64 `json:"totalElements"`
	TotalPages    int   `json:"totalPages"`
}

func FormatTimePtr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339Nano)
	return &s
}

func ToOrderResponse(o *model.Order, includeItems bool) OrderResponse {
	items := make([]OrderItemResponse, 0)
	if includeItems && len(o.Items) > 0 {
		items = make([]OrderItemResponse, 0, len(o.Items))
		for _, it := range o.Items {
			items = append(items, OrderItemResponse{
				LineNo:        it.LineNo,
				ProductKey:    it.ProductKey,
				SellerKey:     it.SellerKey,
				Quantity:      it.Quantity,
				UnitPrice:     it.UnitPrice,
				FreightAmount: it.FreightAmount,
				LineTotal:     it.LineTotal(),
			})
		}
	}
	return OrderResponse{
		ID:                  o.ID,
		OrderKey:            o.OrderKey,
		CustomerKey:         o.CustomerKey,
		UserID:              o.UserID,
		Status:              string(o.Status),
		FailureReason:       o.FailureReason,
		TotalAmount:         o.TotalAmount,
		PurchasedAt:         FormatTimePtr(o.PurchasedAt),
		EstimatedDeliveryAt: FormatTimePtr(o.EstimatedDeliveryAt),
		DeliveredCustomerAt: FormatTimePtr(o.DeliveredCustomerAt),
		Items:               items,
	}
}
