package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/ecommerce/inventory-service/internal/repo"
	"gorm.io/gorm"
)

const (
	StatusReserved  = "RESERVED"
	StatusConfirmed = "CONFIRMED"
	StatusReleased  = "RELEASED"

	ReserveMaxAttempts     = 4
	ReserveInitialBackoff  = 25 * time.Millisecond
	ReserveBackoffMultiple = 2.0
)

var (
	ErrNotFound               = errors.New("stock record not found")
	ErrOptimisticLockExhaust  = errors.New("optimistic lock retry exhausted")
	ErrOptimisticLockConflict = errors.New("optimistic lock conflict")
)

// InsufficientStockError signals that a product cannot satisfy the requested quantity.
type InsufficientStockError struct {
	ProductKey string
	Requested  int
	Available  int
}

func (e *InsufficientStockError) Error() string {
	return fmt.Sprintf("Insufficient stock for %s: requested %d, available %d", e.ProductKey, e.Requested, e.Available)
}

type InventoryService struct {
	repo    *repo.InventoryRepo
	sleepFn func(ctx context.Context, d time.Duration) error
	logger  *slog.Logger
}

func NewInventoryService(r *repo.InventoryRepo, logger *slog.Logger) *InventoryService {
	if logger == nil {
		logger = slog.Default()
	}
	return &InventoryService{
		repo:    r,
		sleepFn: sleepWithContext,
		logger:  logger,
	}
}

func (s *InventoryService) DB() *gorm.DB {
	return s.repo.DB()
}

func (s *InventoryService) FirstTimeSeeing(ctx context.Context, tx *gorm.DB, eventID, eventType string) (bool, error) {
	return s.repo.FirstTimeSeeing(ctx, tx, eventID, eventType)
}

// GetStock returns a single StockResponse or ErrNotFound.
func (s *InventoryService) GetStock(ctx context.Context, productKey string) (dto.StockResponse, error) {
	item, err := s.repo.FindStockByProductKey(ctx, nil, productKey)
	if err != nil {
		return dto.StockResponse{}, err
	}
	if item == nil {
		return dto.StockResponse{}, fmt.Errorf("%w: %s", ErrNotFound, productKey)
	}
	return toStockResponse(*item), nil
}

// GetStockBatch returns matching StockResponse items for the supplied productKeys.
func (s *InventoryService) GetStockBatch(ctx context.Context, productKeys []string) ([]dto.StockResponse, error) {
	items, err := s.repo.FindStockByProductKeys(ctx, productKeys)
	if err != nil {
		return nil, err
	}
	out := make([]dto.StockResponse, 0, len(items))
	for _, it := range items {
		out = append(out, toStockResponse(it))
	}
	return out, nil
}

// SortLines returns a copy of lines sorted ascending by ProductKey to prevent deadlocks
// when two orders touch overlapping products in opposite order.
func SortLines(lines []dto.ReserveLine) []dto.ReserveLine {
	sorted := make([]dto.ReserveLine, len(lines))
	copy(sorted, lines)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ProductKey < sorted[j].ProductKey
	})
	return sorted
}

// Reserve reserves stock for an order with up to 4 optimistic-lock retry attempts
// (25ms initial backoff, multiplier 2.0) in a fresh transaction per attempt.
func (s *InventoryService) Reserve(ctx context.Context, orderKey string, lines []dto.ReserveLine) (int, error) {
	delay := ReserveInitialBackoff
	for attempt := 1; attempt <= ReserveMaxAttempts; attempt++ {
		var reserved int
		err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			n, txErr := s.ReserveInTx(ctx, tx, orderKey, lines)
			if txErr != nil {
				return txErr
			}
			reserved = n
			return nil
		})
		if err == nil {
			return reserved, nil
		}
		var insuff *InsufficientStockError
		if errors.As(err, &insuff) {
			return 0, err
		}
		if errors.Is(err, ErrOptimisticLockConflict) {
			s.logger.Warn("optimistic lock conflict during reserve",
				"orderKey", orderKey, "attempt", attempt, "maxAttempts", ReserveMaxAttempts)
			if attempt < ReserveMaxAttempts {
				if sErr := s.sleepFn(ctx, delay); sErr != nil {
					return 0, sErr
				}
				delay = time.Duration(float64(delay) * ReserveBackoffMultiple)
				continue
			}
			return 0, ErrOptimisticLockExhaust
		}
		return 0, err
	}
	return 0, ErrOptimisticLockExhaust
}

// ReserveInTx reserves all lines inside the caller's active transaction.
// It checks existing reservations for orderKey first (order-level idempotency) and sorts
// lines ascending by ProductKey to avoid cross-order deadlocks.
func (s *InventoryService) ReserveInTx(ctx context.Context, tx *gorm.DB, orderKey string, lines []dto.ReserveLine) (int, error) {
	existing, err := s.repo.FindReservationsByOrderKey(ctx, tx, orderKey)
	if err != nil {
		return 0, err
	}
	if len(existing) > 0 {
		s.logger.Info("order already has reservations; returning idempotently",
			"orderKey", orderKey, "lines", len(existing))
		return len(existing), nil
	}

	sorted := SortLines(lines)
	for _, line := range sorted {
		item, err := s.repo.FindStockByProductKey(ctx, tx, line.ProductKey)
		if err != nil {
			return 0, err
		}
		if item == nil {
			return 0, &InsufficientStockError{
				ProductKey: line.ProductKey,
				Requested:  line.Quantity,
				Available:  0,
			}
		}
		avail := item.Available()
		if avail < line.Quantity {
			return 0, &InsufficientStockError{
				ProductKey: line.ProductKey,
				Requested:  line.Quantity,
				Available:  avail,
			}
		}

		updated, err := s.repo.UpdateStockReservedOptimistic(ctx, tx, item.ID, item.Version, line.Quantity)
		if err != nil {
			if isCheckConstraintViolation(err) {
				return 0, &InsufficientStockError{
					ProductKey: line.ProductKey,
					Requested:  line.Quantity,
					Available:  avail,
				}
			}
			return 0, err
		}
		if !updated {
			return 0, ErrOptimisticLockConflict
		}

		if err := s.repo.InsertReservation(ctx, tx, orderKey, line.ProductKey, line.Quantity, StatusReserved); err != nil {
			if isUniqueConstraintViolation(err) {
				// Concurrent duplicate for the same (order_key, product_key): trigger fresh-tx retry
				// so the next attempt sees the existing reservation rows idempotently.
				return 0, ErrOptimisticLockConflict
			}
			return 0, err
		}
	}
	return len(sorted), nil
}

// Release transitions RESERVED rows for orderKey to RELEASED and decrements quantity_reserved.
// Idempotent by state: already RELEASED or CONFIRMED rows are skipped.
func (s *InventoryService) Release(ctx context.Context, orderKey string) (int, error) {
	var released int
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		n, txErr := s.ReleaseInTx(ctx, tx, orderKey)
		if txErr != nil {
			return txErr
		}
		released = n
		return nil
	})
	return released, err
}

func (s *InventoryService) ReleaseInTx(ctx context.Context, tx *gorm.DB, orderKey string) (int, error) {
	rows, err := s.repo.FindReservationsByOrderKey(ctx, tx, orderKey)
	if err != nil {
		return 0, err
	}
	// Rows are already ordered ascending by product_key.
	released := 0
	for _, r := range rows {
		if r.Status != StatusReserved {
			continue
		}
		if err := s.repo.UpdateStockRelease(ctx, tx, r.ProductKey, r.Quantity); err != nil {
			return 0, err
		}
		if err := s.repo.UpdateReservationStatus(ctx, tx, r.ID, StatusReleased); err != nil {
			return 0, err
		}
		released++
	}
	return released, nil
}

// Confirm transitions RESERVED rows for orderKey to CONFIRMED and decrements both on_hand and reserved.
// Idempotent by state: already CONFIRMED or RELEASED rows are skipped.
func (s *InventoryService) Confirm(ctx context.Context, orderKey string) (int, error) {
	var confirmed int
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		n, txErr := s.ConfirmInTx(ctx, tx, orderKey)
		if txErr != nil {
			return txErr
		}
		confirmed = n
		return nil
	})
	return confirmed, err
}

func (s *InventoryService) ConfirmInTx(ctx context.Context, tx *gorm.DB, orderKey string) (int, error) {
	rows, err := s.repo.FindReservationsByOrderKey(ctx, tx, orderKey)
	if err != nil {
		return 0, err
	}
	confirmed := 0
	for _, r := range rows {
		if r.Status != StatusReserved {
			continue
		}
		if err := s.repo.UpdateStockConfirm(ctx, tx, r.ProductKey, r.Quantity); err != nil {
			return 0, err
		}
		if err := s.repo.UpdateReservationStatus(ctx, tx, r.ID, StatusConfirmed); err != nil {
			return 0, err
		}
		confirmed++
	}
	return confirmed, nil
}

func toStockResponse(item repo.StockItem) dto.StockResponse {
	return dto.StockResponse{
		ProductKey: item.ProductKey,
		OnHand:     item.QuantityOnHand,
		Reserved:   item.QuantityReserved,
		Available:  item.Available(),
	}
}

func isCheckConstraintViolation(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "23514") || strings.Contains(s, "ck_reserved_within_stock") || strings.Contains(s, "ck_stock_non_negative")
}

func isUniqueConstraintViolation(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "23505") || strings.Contains(s, "duplicate key") || strings.Contains(s, "uk_reservations_order_product")
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
