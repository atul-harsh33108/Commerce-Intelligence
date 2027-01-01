package repo

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
)

type StockItem struct {
	ID               int64     `gorm:"column:id;primaryKey"`
	ProductKey       string    `gorm:"column:product_key"`
	QuantityOnHand   int       `gorm:"column:quantity_on_hand"`
	QuantityReserved int       `gorm:"column:quantity_reserved"`
	Version          int64     `gorm:"column:version"`
	CreatedAt        time.Time `gorm:"column:created_at"`
	UpdatedAt        time.Time `gorm:"column:updated_at"`
}

func (StockItem) TableName() string { return "stock_items" }

func (s StockItem) Available() int {
	return s.QuantityOnHand - s.QuantityReserved
}

type Reservation struct {
	ID         int64     `gorm:"column:id;primaryKey"`
	OrderKey   string    `gorm:"column:order_key"`
	ProductKey string    `gorm:"column:product_key"`
	Quantity   int       `gorm:"column:quantity"`
	Status     string    `gorm:"column:status"`
	CreatedAt  time.Time `gorm:"column:created_at"`
	UpdatedAt  time.Time `gorm:"column:updated_at"`
}

func (Reservation) TableName() string { return "reservations" }

type InventoryRepo struct {
	db *gorm.DB
}

func NewInventoryRepo(db *gorm.DB) *InventoryRepo {
	return &InventoryRepo{db: db}
}

func (r *InventoryRepo) DB() *gorm.DB {
	return r.db
}

func (r *InventoryRepo) FindStockByProductKey(ctx context.Context, q *gorm.DB, productKey string) (*StockItem, error) {
	if q == nil {
		q = r.db
	}
	var item StockItem
	err := q.WithContext(ctx).
		Where("product_key = ?", productKey).
		First(&item).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return &item, nil
}

func (r *InventoryRepo) FindStockByProductKeys(ctx context.Context, productKeys []string) ([]StockItem, error) {
	if len(productKeys) == 0 {
		return []StockItem{}, nil
	}
	var items []StockItem
	err := r.db.WithContext(ctx).
		Where("product_key IN ?", productKeys).
		Order("product_key ASC").
		Find(&items).Error
	if err != nil {
		return nil, err
	}
	return items, nil
}

func (r *InventoryRepo) FindReservationsByOrderKey(ctx context.Context, q *gorm.DB, orderKey string) ([]Reservation, error) {
	if q == nil {
		q = r.db
	}
	var rows []Reservation
	err := q.WithContext(ctx).
		Where("order_key = ?", orderKey).
		Order("product_key ASC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// UpdateStockReservedOptimistic increments quantity_reserved and version only if version still matches.
// Returns (true, nil) if the row was updated, (false, nil) on optimistic lock conflict.
func (r *InventoryRepo) UpdateStockReservedOptimistic(ctx context.Context, tx *gorm.DB, id, expectedVersion int64, deltaReserved int) (bool, error) {
	res := tx.WithContext(ctx).Exec(`
		UPDATE stock_items
		SET quantity_reserved = quantity_reserved + $1,
		    version = version + 1,
		    updated_at = now()
		WHERE id = $2 AND version = $3
	`, deltaReserved, id, expectedVersion)
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected == 1, nil
}

func (r *InventoryRepo) UpdateStockRelease(ctx context.Context, tx *gorm.DB, productKey string, qty int) error {
	return tx.WithContext(ctx).Exec(`
		UPDATE stock_items
		SET quantity_reserved = GREATEST(0, quantity_reserved - $1),
		    version = version + 1,
		    updated_at = now()
		WHERE product_key = $2
	`, qty, productKey).Error
}

func (r *InventoryRepo) UpdateStockConfirm(ctx context.Context, tx *gorm.DB, productKey string, qty int) error {
	return tx.WithContext(ctx).Exec(`
		UPDATE stock_items
		SET quantity_on_hand = GREATEST(0, quantity_on_hand - $1),
		    quantity_reserved = GREATEST(0, quantity_reserved - $1),
		    version = version + 1,
		    updated_at = now()
		WHERE product_key = $2
	`, qty, productKey).Error
}

func (r *InventoryRepo) InsertReservation(ctx context.Context, tx *gorm.DB, orderKey, productKey string, qty int, status string) error {
	return tx.WithContext(ctx).Exec(`
		INSERT INTO reservations (order_key, product_key, quantity, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, now(), now())
	`, orderKey, productKey, qty, status).Error
}

func (r *InventoryRepo) UpdateReservationStatus(ctx context.Context, tx *gorm.DB, id int64, status string) error {
	return tx.WithContext(ctx).Exec(`
		UPDATE reservations
		SET status = $1,
		    updated_at = now()
		WHERE id = $2
	`, status, id).Error
}

// FirstTimeSeeing atomically records event_id in processed_events inside tx.
// Returns true if this is the first time seeing event_id, false if it was already processed.
func (r *InventoryRepo) FirstTimeSeeing(ctx context.Context, tx *gorm.DB, eventID, eventType string) (bool, error) {
	res := tx.WithContext(ctx).Exec(`
		INSERT INTO processed_events (event_id, event_type, processed_at)
		VALUES ($1, $2, now())
		ON CONFLICT (event_id) DO NOTHING
	`, eventID, eventType)
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected == 1, nil
}
