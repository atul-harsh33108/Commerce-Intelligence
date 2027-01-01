package model

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

// Product maps directly to public.products (V1__init.sql).
// Never used with GORM AutoMigrate; embedded SQL migrations own the schema.
type Product struct {
	ID          int64            `gorm:"column:id;primaryKey;autoIncrement"`
	ProductKey  string           `gorm:"column:product_key;type:varchar(64);not null;uniqueIndex:uk_products_product_key"`
	Name        string           `gorm:"column:name;type:varchar(200);not null"`
	CategoryKey *string          `gorm:"column:category_key;type:varchar(100)"`
	Category    *string          `gorm:"column:category;type:varchar(100)"`
	Price       *decimal.Decimal `gorm:"column:price;type:numeric(12,2)"`
	WeightGrams *int             `gorm:"column:weight_g"`
	LengthCm    *int             `gorm:"column:length_cm"`
	HeightCm    *int             `gorm:"column:height_cm"`
	WidthCm     *int             `gorm:"column:width_cm"`
	PhotosQty   *int             `gorm:"column:photos_qty"`
	Active      bool             `gorm:"column:active;not null;default:true"`
	Version     int64            `gorm:"column:version;not null;default:0"`
	CreatedAt   time.Time        `gorm:"column:created_at;not null;autoCreateTime"`
	UpdatedAt   time.Time        `gorm:"column:updated_at;not null;autoUpdateTime"`
}

func (Product) TableName() string {
	return "products"
}

// OutboxEvent maps directly to public.outbox_events (V2__outbox.sql + V3__outbox_traceparent.sql).
type OutboxEvent struct {
	EventID       uuid.UUID  `gorm:"column:event_id;type:uuid;primaryKey"`
	AggregateType string     `gorm:"column:aggregate_type;type:varchar(40);not null"`
	AggregateID   string     `gorm:"column:aggregate_id;type:varchar(64);not null"`
	EventType     string     `gorm:"column:event_type;type:varchar(80);not null"`
	Topic         string     `gorm:"column:topic;type:varchar(120);not null"`
	Payload       string     `gorm:"column:payload;type:jsonb;not null"`
	CreatedAt     time.Time  `gorm:"column:created_at;not null"`
	PublishedAt   *time.Time `gorm:"column:published_at"`
	Attempts      int        `gorm:"column:attempts;not null;default:0"`
	LastError     *string    `gorm:"column:last_error;type:varchar(500)"`
	Traceparent   *string    `gorm:"column:traceparent;type:varchar(64)"`
}

func (OutboxEvent) TableName() string {
	return "outbox_events"
}
