package repository

import (
	"context"
	"errors"
	"strings"

	"github.com/ecommerce/catalog-service/internal/model"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
)

var (
	ErrNotFound     = errors.New("product not found")
	ErrDuplicateKey = errors.New("product key already exists")
	ErrOptimistic   = errors.New("optimistic lock conflict")
)

// SortSpec represents one validated ORDER BY field and direction.
type SortSpec struct {
	Field string
	Desc  bool
}

var sortColumnWhitelist = map[string]string{
	"id":          "id",
	"productKey":  "product_key",
	"name":        "name",
	"categoryKey": "category_key",
	"category":    "category",
	"price":       "price",
	"weightGrams": "weight_g",
	"lengthCm":    "length_cm",
	"heightCm":    "height_cm",
	"widthCm":     "width_cm",
	"photosQty":   "photos_qty",
	"active":      "active",
	"createdAt":   "created_at",
	"updatedAt":   "updated_at",
}

// ProductRepository handles PostgreSQL persistence for products.
type ProductRepository struct {
	db *gorm.DB
}

func NewProductRepository(db *gorm.DB) *ProductRepository {
	return &ProductRepository{db: db}
}

func (r *ProductRepository) DB() *gorm.DB { return r.db }

func (r *ProductRepository) FindByID(ctx context.Context, id int64) (*model.Product, error) {
	var p model.Product
	err := r.db.WithContext(ctx).First(&p, id).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &p, nil
}

func (r *ProductRepository) FindByIDTx(ctx context.Context, tx *gorm.DB, id int64) (*model.Product, error) {
	var p model.Product
	err := tx.WithContext(ctx).First(&p, id).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &p, nil
}

func (r *ProductRepository) FindByKey(ctx context.Context, productKey string) (*model.Product, error) {
	var p model.Product
	err := r.db.WithContext(ctx).Where("product_key = ?", productKey).First(&p).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &p, nil
}

func (r *ProductRepository) FindByKeys(ctx context.Context, keys []string) ([]model.Product, error) {
	if len(keys) == 0 {
		return []model.Product{}, nil
	}
	var items []model.Product
	if err := r.db.WithContext(ctx).Where("product_key IN ?", keys).Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

func (r *ProductRepository) Browse(ctx context.Context, category *string, maxPrice *decimal.Decimal, page, size int, sorts []SortSpec) ([]model.Product, int64, error) {
	q := r.db.WithContext(ctx).Model(&model.Product{}).Where("active = true")
	if category != nil && *category != "" {
		q = q.Where("category = ?", *category)
	}
	if maxPrice != nil {
		q = q.Where("price <= ?", *maxPrice)
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	orderClause := BuildOrderClause(sorts)
	var items []model.Product
	err := q.Order(orderClause).
		Offset(page * size).
		Limit(size).
		Find(&items).Error
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// BuildOrderClause builds a safe SQL ORDER BY string using only whitelisted column names.
func BuildOrderClause(sorts []SortSpec) string {
	var parts []string
	for _, s := range sorts {
		col, ok := sortColumnWhitelist[strings.TrimSpace(s.Field)]
		if !ok {
			continue
		}
		dir := "ASC"
		if s.Desc {
			dir = "DESC"
		}
		parts = append(parts, col+" "+dir)
	}
	if len(parts) == 0 {
		return "id ASC"
	}
	return strings.Join(parts, ", ")
}

func (r *ProductRepository) FindDistinctCategories(ctx context.Context) ([]string, error) {
	var cats []string
	err := r.db.WithContext(ctx).
		Model(&model.Product{}).
		Where("active = true AND category IS NOT NULL").
		Distinct("category").
		Order("category ASC").
		Pluck("category", &cats).Error
	if err != nil {
		return nil, err
	}
	if cats == nil {
		cats = []string{}
	}
	return cats, nil
}

func (r *ProductRepository) CreateTx(ctx context.Context, tx *gorm.DB, p *model.Product) error {
	if err := tx.WithContext(ctx).Create(p).Error; err != nil {
		if IsUniqueViolation(err) {
			return ErrDuplicateKey
		}
		return err
	}
	return nil
}

// UpdateOptimisticTx updates mutable fields using WHERE id = ? AND version = ?.
// Does NOT modify product_key, category_key, or active.
func (r *ProductRepository) UpdateOptimisticTx(ctx context.Context, tx *gorm.DB, p *model.Product, expectedVersion int64) error {
	res := tx.WithContext(ctx).
		Model(&model.Product{}).
		Where("id = ? AND version = ?", p.ID, expectedVersion).
		Updates(map[string]any{
			"name":       p.Name,
			"category":   p.Category,
			"price":      p.Price,
			"weight_g":   p.WeightGrams,
			"length_cm":  p.LengthCm,
			"height_cm":  p.HeightCm,
			"width_cm":   p.WidthCm,
			"photos_qty": p.PhotosQty,
			"version":    gorm.Expr("version + 1"),
			"updated_at": gorm.Expr("now()"),
		})
	if res.Error != nil {
		if IsUniqueViolation(res.Error) {
			return ErrDuplicateKey
		}
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrOptimistic
	}
	p.Version = expectedVersion + 1
	return nil
}

// SoftDeleteOptimisticTx marks active=false with optimistic lock check.
func (r *ProductRepository) SoftDeleteOptimisticTx(ctx context.Context, tx *gorm.DB, id, expectedVersion int64) error {
	res := tx.WithContext(ctx).
		Model(&model.Product{}).
		Where("id = ? AND version = ?", id, expectedVersion).
		Updates(map[string]any{
			"active":     false,
			"version":    gorm.Expr("version + 1"),
			"updated_at": gorm.Expr("now()"),
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrOptimistic
	}
	return nil
}

// FindBatchAfterIDTx fetches up to limit products (including active=false) ordered by id ASC.
func (r *ProductRepository) FindBatchAfterIDTx(ctx context.Context, tx *gorm.DB, afterID int64, limit int) ([]model.Product, error) {
	var items []model.Product
	err := tx.WithContext(ctx).
		Where("id > ?", afterID).
		Order("id ASC").
		Limit(limit).
		Find(&items).Error
	if err != nil {
		return nil, err
	}
	return items, nil
}

// IsUniqueViolation detects PostgreSQL SQLSTATE 23505 (unique_violation).
func IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return strings.Contains(err.Error(), "23505") || strings.Contains(strings.ToLower(err.Error()), "duplicate key value")
}
