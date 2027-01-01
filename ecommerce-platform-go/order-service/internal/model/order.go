package model

import (
	"time"

	"github.com/shopspring/decimal"
)

// OrderStatus uses American spelling CANCELED (one L) everywhere in DB rows, JSON responses, and checks.
type OrderStatus string

const (
	StatusCreated         OrderStatus = "CREATED"
	StatusApproved        OrderStatus = "APPROVED"
	StatusProcessing      OrderStatus = "PROCESSING"
	StatusInvoiced        OrderStatus = "INVOICED"
	StatusShipped         OrderStatus = "SHIPPED"
	StatusDelivered       OrderStatus = "DELIVERED"
	StatusUnavailable     OrderStatus = "UNAVAILABLE"
	StatusPending         OrderStatus = "PENDING"
	StatusAwaitingPayment OrderStatus = "AWAITING_PAYMENT"
	StatusConfirmed       OrderStatus = "CONFIRMED"
	StatusCanceled        OrderStatus = "CANCELED"
)

// Order maps directly to public.orders (V1__init.sql + V2__outbox.sql).
type Order struct {
	ID                  int64           `gorm:"column:id;primaryKey;autoIncrement"`
	OrderKey            string          `gorm:"column:order_key;not null;uniqueIndex:uk_orders_order_key"`
	CustomerKey         *string         `gorm:"column:customer_key"`
	UserID              *int64          `gorm:"column:user_id"`
	Status              OrderStatus     `gorm:"column:status;not null"`
	FailureReason       *string         `gorm:"column:failure_reason"`
	TotalAmount         decimal.Decimal `gorm:"column:total_amount;type:numeric(12,2);not null"`
	PurchasedAt         *time.Time      `gorm:"column:purchased_at"`
	ApprovedAt          *time.Time      `gorm:"column:approved_at"`
	DeliveredCarrierAt  *time.Time      `gorm:"column:delivered_carrier_at"`
	DeliveredCustomerAt *time.Time      `gorm:"column:delivered_customer_at"`
	EstimatedDeliveryAt *time.Time      `gorm:"column:estimated_delivery_at"`
	ReservedAt          *time.Time      `gorm:"column:reserved_at"`
	PaidAt              *time.Time      `gorm:"column:paid_at"`
	CompensatedAt       *time.Time      `gorm:"column:compensated_at"`
	Version             int64           `gorm:"column:version;not null"`
	CreatedAt           time.Time       `gorm:"column:created_at;not null"`
	UpdatedAt           time.Time       `gorm:"column:updated_at;not null"`

	Items []OrderItem `gorm:"foreignKey:OrderID;references:ID"`
}

func (Order) TableName() string { return "orders" }

// OrderItem maps directly to public.order_items (V1__init.sql).
type OrderItem struct {
	ID              int64           `gorm:"column:id;primaryKey;autoIncrement"`
	OrderID         int64           `gorm:"column:order_id;not null"`
	LineNo          int             `gorm:"column:line_no;not null"`
	ProductKey      string          `gorm:"column:product_key;not null"`
	SellerKey       *string         `gorm:"column:seller_key"`
	Quantity        int             `gorm:"column:quantity;not null"`
	UnitPrice       decimal.Decimal `gorm:"column:unit_price;type:numeric(12,2);not null"`
	FreightAmount   decimal.Decimal `gorm:"column:freight_amount;type:numeric(12,2);not null"`
	ShippingLimitAt *time.Time      `gorm:"column:shipping_limit_at"`
}

func (OrderItem) TableName() string { return "order_items" }

// LineTotal returns (unitPrice * quantity) + freightAmount.
func (it OrderItem) LineTotal() decimal.Decimal {
	return it.UnitPrice.Mul(decimal.NewFromInt(int64(it.Quantity))).Add(it.FreightAmount)
}
