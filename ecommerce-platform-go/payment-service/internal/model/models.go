package model

import (
	"time"

	"github.com/shopspring/decimal"
)

const (
	StatusCaptured = "CAPTURED"
	StatusDeclined = "DECLINED"
	StatusRefunded = "REFUNDED"

	MethodCreditCard = "CREDIT_CARD"
	MethodBoleto     = "BOLETO"
	MethodVoucher    = "VOUCHER"
	MethodDebitCard  = "DEBIT_CARD"
	MethodNotDefined = "NOT_DEFINED"
)

// ValidMethods lists all accepted payment methods.
var ValidMethods = map[string]bool{
	MethodCreditCard: true,
	MethodBoleto:     true,
	MethodVoucher:    true,
	MethodDebitCard:  true,
	MethodNotDefined: true,
}

// Payment maps directly to public.payments (V1__init.sql).
type Payment struct {
	ID                int64           `gorm:"column:id;primaryKey;autoIncrement"`
	OrderKey          string          `gorm:"column:order_key;not null"`
	PaymentSequential int             `gorm:"column:payment_sequential;not null;default:1"`
	Method            string          `gorm:"column:method;not null"`
	Installments      int             `gorm:"column:installments;not null;default:1"`
	Amount            decimal.Decimal `gorm:"column:amount;type:numeric(12,2);not null"`
	Status            string          `gorm:"column:status;not null"`
	FailureReason     *string         `gorm:"column:failure_reason"`
	IdempotencyKey    string          `gorm:"column:idempotency_key;not null;uniqueIndex:uk_payments_idempotency"`
	Version           int64           `gorm:"column:version;not null;default:0"`
	CreatedAt         time.Time       `gorm:"column:created_at;not null;default:now()"`
	UpdatedAt         time.Time       `gorm:"column:updated_at;not null;default:now()"`
}

func (Payment) TableName() string {
	return "payments"
}
