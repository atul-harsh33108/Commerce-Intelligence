package dto

import (
	"time"

	"github.com/ecommerce/payment-service/internal/model"
	"github.com/shopspring/decimal"
)

func init() {
	// Ensure numeric JSON serialization for decimals (e.g. 59.90, never "59.90").
	decimal.MarshalJSONWithoutQuotes = true
}

// PaymentRequest matches POST /api/payments body.
type PaymentRequest struct {
	OrderKey     string           `json:"orderKey"`
	Sequential   *int             `json:"sequential"`
	Method       string           `json:"method"`
	Installments *int             `json:"installments"`
	Amount       *decimal.Decimal `json:"amount"`
}

// PaymentResponse matches docs/go-port-contracts.md Section 8.2.
// Nullable fields (FailureReason) serialize explicitly as JSON null (no omitempty).
type PaymentResponse struct {
	ID            int64           `json:"id"`
	OrderKey      string          `json:"orderKey"`
	Sequential    int             `json:"sequential"`
	Method        string          `json:"method"`
	Installments  int             `json:"installments"`
	Amount        decimal.Decimal `json:"amount"`
	Status        string          `json:"status"`
	FailureReason *string         `json:"failureReason"`
	CreatedAt     time.Time       `json:"createdAt"`
}

// FromModel converts a Payment model to a PaymentResponse DTO.
func FromModel(p model.Payment) PaymentResponse {
	return PaymentResponse{
		ID:            p.ID,
		OrderKey:      p.OrderKey,
		Sequential:    p.PaymentSequential,
		Method:        p.Method,
		Installments:  p.Installments,
		Amount:        p.Amount,
		Status:        p.Status,
		FailureReason: p.FailureReason,
		CreatedAt:     p.CreatedAt.UTC(),
	}
}

// ErrorResponse matches the platform standard error envelope (Section 1.2).
// Only FieldErrors uses omitempty.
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

func NewValidationErrorResponse(message, path string, fields map[string]string) ErrorResponse {
	return ErrorResponse{
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Status:      400,
		Error:       "Bad Request",
		Message:     message,
		Path:        path,
		FieldErrors: fields,
	}
}

// InventoryReservedEvent is consumed from ecommerce.inventory.reserved.
type InventoryReservedEvent struct {
	OrderKey      string          `json:"orderKey"`
	Amount        decimal.Decimal `json:"amount"`
	LinesReserved int             `json:"linesReserved"`
	OccurredAt    time.Time       `json:"occurredAt"`
}

// PaymentCompletedEvent is emitted to ecommerce.payment.completed.
type PaymentCompletedEvent struct {
	OrderKey   string          `json:"orderKey"`
	PaymentID  int64           `json:"paymentId"`
	Amount     decimal.Decimal `json:"amount"`
	OccurredAt time.Time       `json:"occurredAt"`
}

// PaymentFailedEvent is emitted to ecommerce.payment.failed.
type PaymentFailedEvent struct {
	OrderKey   string    `json:"orderKey"`
	Reason     string    `json:"reason"`
	OccurredAt time.Time `json:"occurredAt"`
}
