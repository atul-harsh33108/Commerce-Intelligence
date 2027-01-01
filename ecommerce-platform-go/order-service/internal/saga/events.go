package saga

import "github.com/shopspring/decimal"

// InventoryReservedEvent is consumed from ecommerce.inventory.reserved.
type InventoryReservedEvent struct {
	OrderKey      string          `json:"orderKey"`
	Amount        decimal.Decimal `json:"amount"`
	LinesReserved int             `json:"linesReserved"`
	OccurredAt    string          `json:"occurredAt"`
}

// InventoryFailedEvent is consumed from ecommerce.inventory.failed.
type InventoryFailedEvent struct {
	OrderKey   string `json:"orderKey"`
	ProductKey string `json:"productKey"`
	Reason     string `json:"reason"`
	OccurredAt string `json:"occurredAt"`
}

// PaymentCompletedEvent is consumed from ecommerce.payment.completed.
type PaymentCompletedEvent struct {
	OrderKey   string          `json:"orderKey"`
	PaymentID  int64           `json:"paymentId"`
	Amount     decimal.Decimal `json:"amount"`
	OccurredAt string          `json:"occurredAt"`
}

// PaymentFailedEvent is consumed from ecommerce.payment.failed.
type PaymentFailedEvent struct {
	OrderKey   string `json:"orderKey"`
	Reason     string `json:"reason"`
	OccurredAt string `json:"occurredAt"`
}
