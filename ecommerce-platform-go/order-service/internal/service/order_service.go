package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/dto"
	"github.com/ecommerce/order-service/internal/model"
	"github.com/ecommerce/order-service/internal/outbox"
	"github.com/ecommerce/order-service/internal/security"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

// FlatFreight is the per-line shipping fee (15.00).
var FlatFreight = decimal.RequireFromString("15.00")

const (
	MaxFailureReasonLen = 255
	AggregateTypeOrder  = "Order"
)

// OrderPlacedEvent is published on ecommerce.order.placed via the outbox.
type OrderPlacedEvent struct {
	OrderKey    string                `json:"orderKey"`
	UserID      *int64                `json:"userId"`
	CustomerKey *string               `json:"customerKey"`
	TotalAmount decimal.Decimal       `json:"totalAmount"`
	Lines       []OrderPlacedEventLn  `json:"lines"`
	OccurredAt  string                `json:"occurredAt"`
}

type OrderPlacedEventLn struct {
	ProductKey string          `json:"productKey"`
	Quantity   int             `json:"quantity"`
	UnitPrice  decimal.Decimal `json:"unitPrice"`
}

// OrderConfirmedEvent is published on ecommerce.order.confirmed via the outbox.
type OrderConfirmedEvent struct {
	OrderKey    string          `json:"orderKey"`
	UserID      *int64          `json:"userId"`
	TotalAmount decimal.Decimal `json:"totalAmount"`
	OccurredAt  string          `json:"occurredAt"`
}

// OrderCancelledEvent is published on ecommerce.order.cancelled via the outbox.
type OrderCancelledEvent struct {
	OrderKey     string `json:"orderKey"`
	Reason       string `json:"reason"`
	NeedsRelease bool   `json:"needsRelease"`
	OccurredAt   string `json:"occurredAt"`
}

type TopicsConfig struct {
	OrderPlaced    string
	OrderConfirmed string
	OrderCancelled string
}

// OrderService implements order placement, querying, confirmation, and cancellation.
type OrderService struct {
	db        *gorm.DB
	catalog   client.CatalogGateway
	inventory client.InventoryGateway
	outbox    *outbox.OutboxWriter
	topics    TopicsConfig
	logger    *slog.Logger
}

func NewOrderService(
	db *gorm.DB,
	catalog client.CatalogGateway,
	inventory client.InventoryGateway,
	writer *outbox.OutboxWriter,
	topics TopicsConfig,
	logger *slog.Logger,
) *OrderService {
	if logger == nil {
		logger = slog.Default()
	}
	if writer == nil {
		writer = outbox.NewOutboxWriter(logger)
	}
	return &OrderService{
		db:        db,
		catalog:   catalog,
		inventory: inventory,
		outbox:    writer,
		topics:    topics,
		logger:    logger,
	}
}

// Place validates the request, looks up authoritative prices from catalog-service, and
// atomically writes the order, order_items, and OrderPlaced outbox event inside ONE tx.
// If callerTx is non-nil (used by OutboxAtomicityTest rollback counterfactual), Place executes
// inside that existing transaction rather than committing its own.
func (s *OrderService) Place(ctx context.Context, req dto.PlaceOrderRequest, caller security.Claims) (*dto.OrderResponse, error) {
	if fieldErrs := validatePlaceRequest(req); len(fieldErrs) > 0 {
		return nil, BadRequest("Request validation failed.", fieldErrs)
	}

	keys := make([]string, 0, len(req.Lines))
	seen := make(map[string]struct{}, len(req.Lines))
	for _, ln := range req.Lines {
		k := strings.TrimSpace(ln.ProductKey)
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}

	snapshots, err := s.catalog.PriceLookup(ctx, keys)
	if err != nil {
		var catErr *client.CatalogUnavailableError
		if errors.As(err, &catErr) {
			return nil, ServiceUnavailable(catErr.Error(), "5")
		}
		return nil, err
	}

	var missing []string
	var notForSale []string
	for _, k := range keys {
		snap, ok := snapshots[k]
		if !ok {
			missing = append(missing, k)
			continue
		}
		if !snap.Active || snap.Price == nil {
			notForSale = append(notForSale, k)
		}
	}
	if len(missing) > 0 {
		return nil, errUnknownProducts(missing)
	}
	if len(notForSale) > 0 {
		return nil, errNotForSale(notForSale)
	}

	now := time.Now().UTC()
	orderKey := uuid.NewString()
	customerKey := caller.Subject
	var userID *int64
	if caller.HasUserID {
		uid := caller.UserID
		userID = &uid
	}

	items := make([]model.OrderItem, 0, len(req.Lines))
	eventLines := make([]OrderPlacedEventLn, 0, len(req.Lines))
	total := decimal.Zero

	for i, ln := range req.Lines {
		k := strings.TrimSpace(ln.ProductKey)
		snap := snapshots[k]
		unitPrice := *snap.Price
		lineTotal := unitPrice.Mul(decimal.NewFromInt(int64(ln.Quantity))).Add(FlatFreight)
		total = total.Add(lineTotal)

		items = append(items, model.OrderItem{
			LineNo:        i + 1,
			ProductKey:    k,
			Quantity:      ln.Quantity,
			UnitPrice:     unitPrice,
			FreightAmount: FlatFreight,
		})
		eventLines = append(eventLines, OrderPlacedEventLn{
			ProductKey: k,
			Quantity:   ln.Quantity,
			UnitPrice:  unitPrice,
		})
	}

	order := model.Order{
		OrderKey:    orderKey,
		CustomerKey: &customerKey,
		UserID:      userID,
		Status:      model.StatusPending,
		TotalAmount: total,
		PurchasedAt: &now,
		Version:     0,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	// CRITICAL Zipkin span contract (scripts/show_trace.py): tag the active span with order.key.
	if span := trace.SpanFromContext(ctx); span != nil && span.SpanContext().IsValid() {
		span.SetAttributes(attribute.String("order.key", order.OrderKey))
	}

	runInTx := func(tx *gorm.DB) error {
		if err := tx.WithContext(ctx).Create(&order).Error; err != nil {
			return fmt.Errorf("create order: %w", err)
		}
		for i := range items {
			items[i].OrderID = order.ID
		}
		if err := tx.WithContext(ctx).Create(&items).Error; err != nil {
			return fmt.Errorf("create order items: %w", err)
		}
		order.Items = items

		ev := OrderPlacedEvent{
			OrderKey:    order.OrderKey,
			UserID:      order.UserID,
			CustomerKey: order.CustomerKey,
			TotalAmount: order.TotalAmount,
			Lines:       eventLines,
			OccurredAt:  now.Format(time.RFC3339Nano),
		}
		if _, err := s.outbox.Append(ctx, tx, AggregateTypeOrder, order.OrderKey, "OrderPlaced", s.topics.OrderPlaced, ev); err != nil {
			return err
		}
		return nil
	}

	if err := s.execTx(ctx, runInTx); err != nil {
		return nil, err
	}

	resp := dto.ToOrderResponse(&order, true)
	return &resp, nil
}

// PlaceInTx executes order placement inside an already-open caller transaction.
// Used to test the counterfactual rollback invariant (order + event roll back together).
func (s *OrderService) PlaceInTx(ctx context.Context, tx *gorm.DB, req dto.PlaceOrderRequest, caller security.Claims) (*dto.OrderResponse, error) {
	clone := *s
	clone.db = tx
	return clone.Place(ctx, req, caller)
}

func (s *OrderService) execTx(ctx context.Context, fn func(tx *gorm.DB) error) error {
	// If s.db is already inside a transaction (SavePoint support in GORM), Transaction() uses a savepoint.
	return s.db.WithContext(ctx).Transaction(fn)
}

func (s *OrderService) GetByID(ctx context.Context, id int64, caller security.Claims) (*dto.OrderResponse, error) {
	var order model.Order
	err := s.db.WithContext(ctx).
		Preload("Items", func(db *gorm.DB) *gorm.DB { return db.Order("line_no ASC") }).
		First(&order, id).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, NotFound(fmt.Sprintf("No order with id %d", id))
		}
		return nil, err
	}
	if err := checkOwnership(&order, caller); err != nil {
		return nil, err
	}
	resp := dto.ToOrderResponse(&order, true)
	return &resp, nil
}

func (s *OrderService) GetByOrderKey(ctx context.Context, orderKey string, caller security.Claims) (*dto.OrderResponse, error) {
	var order model.Order
	err := s.db.WithContext(ctx).
		Preload("Items", func(db *gorm.DB) *gorm.DB { return db.Order("line_no ASC") }).
		Where("order_key = ?", orderKey).
		First(&order).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, NotFound(fmt.Sprintf("No order with key %s", orderKey))
		}
		return nil, err
	}
	if err := checkOwnership(&order, caller); err != nil {
		return nil, err
	}
	resp := dto.ToOrderResponse(&order, true)
	return &resp, nil
}

// ListMine returns a PageResponse of the caller's orders sorted by created_at DESC with "items": [].
func (s *OrderService) ListMine(ctx context.Context, caller security.Claims, page, size int) (*dto.PageResponse[dto.OrderResponse], error) {
	if page < 0 {
		page = 0
	}
	if size <= 0 {
		size = 20
	}
	if size > 100 {
		size = 100
	}

	q := s.db.WithContext(ctx).Model(&model.Order{})
	if caller.HasUserID {
		q = q.Where("user_id = ?", caller.UserID)
	} else {
		q = q.Where("customer_key = ?", caller.Subject)
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, err
	}

	var rows []model.Order
	if err := q.Order("created_at DESC").Offset(page * size).Limit(size).Find(&rows).Error; err != nil {
		return nil, err
	}

	content := make([]dto.OrderResponse, 0, len(rows))
	for i := range rows {
		content = append(content, dto.ToOrderResponse(&rows[i], false))
	}
	totalPages := 0
	if size > 0 && total > 0 {
		totalPages = int((total + int64(size) - 1) / int64(size))
	}
	return &dto.PageResponse[dto.OrderResponse]{
		Content:       content,
		Page:          page,
		Size:          size,
		TotalElements: total,
		TotalPages:    totalPages,
	}, nil
}

// Confirm synchronously confirms inventory and marks the order CONFIRMED (ADMIN only).
func (s *OrderService) Confirm(ctx context.Context, orderKey string) (*dto.OrderResponse, error) {
	var order model.Order
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Preload("Items", func(db *gorm.DB) *gorm.DB { return db.Order("line_no ASC") }).
			Where("order_key = ?", orderKey).First(&order).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return NotFound(fmt.Sprintf("No order with key %s", orderKey))
			}
			return err
		}
		if s.inventory != nil {
			_ = s.inventory.Confirm(ctx, orderKey)
		}
		now := time.Now().UTC()
		order.Status = model.StatusConfirmed
		order.ApprovedAt = &now
		order.UpdatedAt = now
		if err := tx.Model(&model.Order{}).Where("id = ?", order.ID).Updates(map[string]any{
			"status":      model.StatusConfirmed,
			"approved_at": now,
			"updated_at":  now,
			"version":     gorm.Expr("version + 1"),
		}).Error; err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	resp := dto.ToOrderResponse(&order, true)
	return &resp, nil
}

// Cancel synchronously releases inventory and marks the order CANCELED.
// Returns 403 if the order is already CONFIRMED.
func (s *OrderService) Cancel(ctx context.Context, orderKey, reason string, caller security.Claims) (*dto.OrderResponse, error) {
	if strings.TrimSpace(reason) == "" {
		reason = "Cancelled by request"
	}
	var order model.Order
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Preload("Items", func(db *gorm.DB) *gorm.DB { return db.Order("line_no ASC") }).
			Where("order_key = ?", orderKey).First(&order).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return NotFound(fmt.Sprintf("No order with key %s", orderKey))
			}
			return err
		}
		if err := checkOwnership(&order, caller); err != nil {
			return err
		}
		if order.Status == model.StatusConfirmed {
			return Forbidden(fmt.Sprintf("Order %s is already confirmed; cancellation requires a refund.", orderKey))
		}
		if s.inventory != nil {
			_ = s.inventory.Release(ctx, orderKey)
		}
		now := time.Now().UTC()
		dbReason := TruncateReason(reason)
		order.Status = model.StatusCanceled
		order.FailureReason = &dbReason
		order.CompensatedAt = &now
		order.UpdatedAt = now
		if err := tx.Model(&model.Order{}).Where("id = ?", order.ID).Updates(map[string]any{
			"status":         model.StatusCanceled,
			"failure_reason": dbReason,
			"compensated_at": now,
			"updated_at":     now,
			"version":        gorm.Expr("version + 1"),
		}).Error; err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	resp := dto.ToOrderResponse(&order, true)
	return &resp, nil
}

func checkOwnership(o *model.Order, caller security.Claims) error {
	if strings.EqualFold(caller.Role, "ADMIN") {
		return nil
	}
	if o.UserID != nil && caller.HasUserID && *o.UserID == caller.UserID {
		return nil
	}
	if o.CustomerKey != nil && caller.Subject != "" && *o.CustomerKey == caller.Subject {
		return nil
	}
	return Forbidden("This order belongs to someone else.")
}

func validatePlaceRequest(req dto.PlaceOrderRequest) map[string]string {
	errs := make(map[string]string)
	if len(req.Lines) < 1 || len(req.Lines) > 50 {
		errs["lines"] = "lines must contain between 1 and 50 items"
		return errs
	}
	for i, ln := range req.Lines {
		if strings.TrimSpace(ln.ProductKey) == "" {
			errs[fmt.Sprintf("lines[%d].productKey", i)] = "productKey must not be blank"
		}
		if ln.Quantity < 1 || ln.Quantity > 100 {
			errs[fmt.Sprintf("lines[%d].quantity", i)] = "quantity must be between 1 and 100"
		}
	}
	return errs
}

// TruncateReason caps failure_reason at 255 characters for PostgreSQL storage.
func TruncateReason(reason string) string {
	if len(reason) <= MaxFailureReasonLen {
		return reason
	}
	return reason[:MaxFailureReasonLen]
}
