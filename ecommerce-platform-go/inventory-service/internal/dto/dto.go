package dto

import (
	"time"

	"github.com/shopspring/decimal"
)

// ErrorResponse matches docs/go-port-contracts.md Section 1.2.
// Only FieldErrors omits when null/empty.
type ErrorResponse struct {
	Timestamp   string            `json:"timestamp"`
	Status      int               `json:"status"`
	Error       string            `json:"error"`
	Message     string            `json:"message"`
	Path        string            `json:"path"`
	FieldErrors map[string]string `json:"fieldErrors,omitempty"`
}

func NewErrorResponse(status int, errText, message, path string) ErrorResponse {
	return ErrorResponse{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Status:    status,
		Error:     errText,
		Message:   message,
		Path:      path,
	}
}

func NewValidationErrorResponse(path string, fieldErrors map[string]string) ErrorResponse {
	return ErrorResponse{
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Status:      400,
		Error:       "Bad Request",
		Message:     "Request validation failed.",
		Path:        path,
		FieldErrors: fieldErrors,
	}
}

// StockResponse matches GET /api/inventory/:productKey and GET /api/inventory?productKeys=...
type StockResponse struct {
	ProductKey string `json:"productKey"`
	OnHand     int    `json:"onHand"`
	Reserved   int    `json:"reserved"`
	Available  int    `json:"available"`
}

// ReserveLine is a single requested item inside ReserveRequest.
type ReserveLine struct {
	ProductKey string `json:"productKey"`
	Quantity   int    `json:"quantity"`
}

// ReserveRequest matches POST /api/inventory/reserve.
type ReserveRequest struct {
	OrderKey string        `json:"orderKey"`
	Lines    []ReserveLine `json:"lines"`
}

// ReservationResponse matches reserve, release, and confirm endpoints.
type ReservationResponse struct {
	OrderKey      string `json:"orderKey"`
	LinesReserved int    `json:"linesReserved"`
}

// OrderPlacedEvent is consumed from ecommerce.order.placed.
type OrderPlacedEvent struct {
	OrderKey    string          `json:"orderKey"`
	TotalAmount decimal.Decimal `json:"totalAmount"`
	Lines       []ReserveLine   `json:"lines"`
	OccurredAt  string          `json:"occurredAt"`
}

// PaymentCompletedEvent is consumed from ecommerce.payment.completed.
type PaymentCompletedEvent struct {
	OrderKey   string `json:"orderKey"`
	PaymentID  int64  `json:"paymentId"`
	OccurredAt string `json:"occurredAt"`
}

// OrderCancelledEvent is consumed from ecommerce.order.cancelled.
type OrderCancelledEvent struct {
	OrderKey   string `json:"orderKey"`
	Reason     string `json:"reason"`
	OccurredAt string `json:"occurredAt"`
}

// InventoryReservedEvent is emitted to ecommerce.inventory.reserved via the outbox.
type InventoryReservedEvent struct {
	OrderKey      string          `json:"orderKey"`
	Amount        decimal.Decimal `json:"amount"`
	LinesReserved int             `json:"linesReserved"`
	OccurredAt    string          `json:"occurredAt"`
}

// InventoryFailedEvent is emitted to ecommerce.inventory.failed via the outbox.
type InventoryFailedEvent struct {
	OrderKey   string `json:"orderKey"`
	ProductKey string `json:"productKey"`
	Reason     string `json:"reason"`
	OccurredAt string `json:"occurredAt"`
}
