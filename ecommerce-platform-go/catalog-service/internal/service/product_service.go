package service

import (
	"context"
	"log/slog"
	"time"

	"github.com/ecommerce/catalog-service/internal/cache"
	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/ecommerce/catalog-service/internal/model"
	"github.com/ecommerce/catalog-service/internal/outbox"
	"github.com/ecommerce/catalog-service/internal/repository"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
)

const (
	AggregateTypeProduct    = "Product"
	EventTypeProductUpdated = "ProductUpdated"
)

// ProductService orchestrates catalog reads/writes, Redis cache-aside + eviction,
// and transactional outbox event emission.
type ProductService struct {
	repo    *repository.ProductRepository
	cache   cache.ProductCache
	outbox  *outbox.OutboxWriter
	topicFn func() string
	logger  *slog.Logger
}

func NewProductService(
	repo *repository.ProductRepository,
	productCache cache.ProductCache,
	writer *outbox.OutboxWriter,
	topicFn func() string,
	logger *slog.Logger,
) *ProductService {
	if topicFn == nil {
		topicFn = func() string { return "ecommerce.product.updated" }
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ProductService{
		repo:    repo,
		cache:   productCache,
		outbox:  writer,
		topicFn: topicFn,
		logger:  logger,
	}
}

func (s *ProductService) announce(ctx context.Context, tx *gorm.DB, p model.Product) error {
	ev := dto.ProductUpdatedFromModel(p, time.Now().UTC())
	_, err := s.outbox.Append(ctx, tx, AggregateTypeProduct, p.ProductKey, EventTypeProductUpdated, s.topicFn(), ev)
	return err
}

func (s *ProductService) GetByID(ctx context.Context, id int64) (dto.ProductResponse, error) {
	if s.cache != nil {
		if cached, ok := s.cache.GetProductByID(ctx, id); ok {
			return *cached, nil
		}
	}
	p, err := s.repo.FindByID(ctx, id)
	if err != nil {
		return dto.ProductResponse{}, err
	}
	resp := dto.ProductResponseFromModel(*p)
	if s.cache != nil {
		s.cache.SetProductByID(ctx, id, resp)
	}
	return resp, nil
}

func (s *ProductService) GetByKey(ctx context.Context, productKey string) (dto.ProductResponse, error) {
	if s.cache != nil {
		if cached, ok := s.cache.GetProductByKey(ctx, productKey); ok {
			return *cached, nil
		}
	}
	p, err := s.repo.FindByKey(ctx, productKey)
	if err != nil {
		return dto.ProductResponse{}, err
	}
	resp := dto.ProductResponseFromModel(*p)
	if s.cache != nil {
		s.cache.SetProductByKey(ctx, productKey, resp)
	}
	return resp, nil
}

func (s *ProductService) GetByKeys(ctx context.Context, productKeys []string) ([]dto.ProductResponse, error) {
	if len(productKeys) == 0 {
		return []dto.ProductResponse{}, nil
	}
	items, err := s.repo.FindByKeys(ctx, productKeys)
	if err != nil {
		return nil, err
	}
	out := make([]dto.ProductResponse, 0, len(items))
	for _, p := range items {
		out = append(out, dto.ProductResponseFromModel(p))
	}
	return out, nil
}

func (s *ProductService) Browse(ctx context.Context, category *string, maxPrice *decimal.Decimal, page, size int, sorts []repository.SortSpec) (dto.PageResponse[dto.ProductResponse], error) {
	items, total, err := s.repo.Browse(ctx, category, maxPrice, page, size, sorts)
	if err != nil {
		return dto.PageResponse[dto.ProductResponse]{}, err
	}
	content := make([]dto.ProductResponse, 0, len(items))
	for _, p := range items {
		content = append(content, dto.ProductResponseFromModel(p))
	}
	return dto.NewPageResponse(content, page, size, total), nil
}

func (s *ProductService) Categories(ctx context.Context) ([]string, error) {
	if s.cache != nil {
		if cached, ok := s.cache.GetCategories(ctx); ok {
			return cached, nil
		}
	}
	cats, err := s.repo.FindDistinctCategories(ctx)
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		s.cache.SetCategories(ctx, cats)
	}
	return cats, nil
}

func (s *ProductService) Create(ctx context.Context, req dto.ProductRequest) (dto.ProductResponse, error) {
	p := model.Product{
		ProductKey:  req.ProductKey,
		Name:        req.Name,
		CategoryKey: nil,
		Category:    req.Category,
		Price:       req.Price,
		WeightGrams: req.WeightGrams,
		LengthCm:    req.LengthCm,
		HeightCm:    req.HeightCm,
		WidthCm:     req.WidthCm,
		PhotosQty:   req.PhotosQty,
		Active:      true,
	}

	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := s.repo.CreateTx(ctx, tx, &p); err != nil {
			return err
		}
		return s.announce(ctx, tx, p)
	})
	if err != nil {
		return dto.ProductResponse{}, err
	}

	// Eviction matrix: create -> catalog::catalog:categories::*
	if s.cache != nil {
		s.cache.EvictCategories(ctx)
	}
	s.logger.Info("created product", "id", p.ID, "productKey", p.ProductKey)
	return dto.ProductResponseFromModel(p), nil
}

func (s *ProductService) Update(ctx context.Context, id int64, req dto.ProductRequest) (dto.ProductResponse, error) {
	var updated model.Product
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		existing, err := s.repo.FindByIDTx(ctx, tx, id)
		if err != nil {
			return err
		}
		expectedVersion := existing.Version

		// Do NOT overwrite productKey, categoryKey, or active.
		existing.Name = req.Name
		existing.Category = req.Category
		existing.Price = req.Price
		existing.WeightGrams = req.WeightGrams
		existing.LengthCm = req.LengthCm
		existing.HeightCm = req.HeightCm
		existing.WidthCm = req.WidthCm
		existing.PhotosQty = req.PhotosQty

		if err := s.repo.UpdateOptimisticTx(ctx, tx, existing, expectedVersion); err != nil {
			return err
		}
		updated = *existing
		return s.announce(ctx, tx, updated)
	})
	if err != nil {
		return dto.ProductResponse{}, err
	}

	// Eviction matrix: update(id) -> product:id::<id> + product:key::*
	if s.cache != nil {
		s.cache.EvictProductID(ctx, id)
		s.cache.EvictAllProductKeys(ctx)
	}
	s.logger.Info("updated product", "id", id, "productKey", updated.ProductKey)
	return dto.ProductResponseFromModel(updated), nil
}

func (s *ProductService) Delete(ctx context.Context, id int64) error {
	var productKey string
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		existing, err := s.repo.FindByIDTx(ctx, tx, id)
		if err != nil {
			return err
		}
		expectedVersion := existing.Version
		productKey = existing.ProductKey

		if err := s.repo.SoftDeleteOptimisticTx(ctx, tx, id, expectedVersion); err != nil {
			return err
		}
		existing.Active = false
		return s.announce(ctx, tx, *existing)
	})
	if err != nil {
		return err
	}

	// Eviction matrix: delete(id) -> product:id::<id> + product:key::* + catalog:categories::*
	if s.cache != nil {
		s.cache.EvictProductID(ctx, id)
		s.cache.EvictAllProductKeys(ctx)
		s.cache.EvictCategories(ctx)
	}
	s.logger.Info("deactivated product", "id", id, "productKey", productKey)
	return nil
}

func (s *ProductService) ReindexAll(ctx context.Context, batchSize int) (int64, error) {
	if batchSize < 1 {
		batchSize = 1
	} else if batchSize > 2000 {
		batchSize = 2000
	}

	var queued int64
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var lastID int64
		for {
			slice, err := s.repo.FindBatchAfterIDTx(ctx, tx, lastID, batchSize)
			if err != nil {
				return err
			}
			if len(slice) == 0 {
				break
			}
			for _, p := range slice {
				if err := s.announce(ctx, tx, p); err != nil {
					return err
				}
				queued++
				lastID = p.ID
			}
			if len(slice) < batchSize {
				break
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	s.logger.Info("queued ProductUpdated events for reindexing", "queued", queued)
	return queued, nil
}
