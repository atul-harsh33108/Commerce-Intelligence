package dto

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ecommerce/catalog-service/internal/model"
	"github.com/shopspring/decimal"
)

func init() {
	// Critical wire contract (docs/go-port-contracts.md Section 1.3):
	// prices serialize as JSON numbers (e.g. 59.90), never quoted strings.
	decimal.MarshalJSONWithoutQuotes = true
}

// ErrorResponse matches docs/go-port-contracts.md Section 1.2.
// Only FieldErrors uses omitempty; all other fields are always serialized.
type ErrorResponse struct {
	Timestamp   time.Time         `json:"timestamp"`
	Status      int               `json:"status"`
	Error       string            `json:"error"`
	Message     string            `json:"message"`
	Path        string            `json:"path"`
	FieldErrors map[string]string `json:"fieldErrors,omitempty"`
}

func NewErrorResponse(status int, errText, message, path string) ErrorResponse {
	return ErrorResponse{
		Timestamp: time.Now().UTC(),
		Status:    status,
		Error:     errText,
		Message:   message,
		Path:      path,
	}
}

func NewValidationErrorResponse(path string, fieldErrors map[string]string) ErrorResponse {
	return ErrorResponse{
		Timestamp:   time.Now().UTC(),
		Status:      400,
		Error:       "Bad Request",
		Message:     "Request validation failed.",
		Path:        path,
		FieldErrors: fieldErrors,
	}
}

// ProductResponse excludes categoryKey, version, createdAt, updatedAt.
// Nullable fields serialize explicitly as JSON null (no omitempty).
type ProductResponse struct {
	ID          int64            `json:"id"`
	ProductKey  string           `json:"productKey"`
	Name        string           `json:"name"`
	Category    *string          `json:"category"`
	Price       *decimal.Decimal `json:"price"`
	WeightGrams *int             `json:"weightGrams"`
	LengthCm    *int             `json:"lengthCm"`
	HeightCm    *int             `json:"heightCm"`
	WidthCm     *int             `json:"widthCm"`
	PhotosQty   *int             `json:"photosQty"`
	Active      bool             `json:"active"`
}

func ProductResponseFromModel(p model.Product) ProductResponse {
	return ProductResponse{
		ID:          p.ID,
		ProductKey:  p.ProductKey,
		Name:        p.Name,
		Category:    p.Category,
		Price:       p.Price,
		WeightGrams: p.WeightGrams,
		LengthCm:    p.LengthCm,
		HeightCm:    p.HeightCm,
		WidthCm:     p.WidthCm,
		PhotosQty:   p.PhotosQty,
		Active:      p.Active,
	}
}

// ProductRequest is the create/update HTTP payload.
type ProductRequest struct {
	ProductKey  string           `json:"productKey"`
	Name        string           `json:"name"`
	Category    *string          `json:"category"`
	Price       *decimal.Decimal `json:"price"`
	WeightGrams *int             `json:"weightGrams"`
	LengthCm    *int             `json:"lengthCm"`
	HeightCm    *int             `json:"heightCm"`
	WidthCm     *int             `json:"widthCm"`
	PhotosQty   *int             `json:"photosQty"`
}

// Validate mirrors Jakarta Bean Validation annotations on ProductDtos.ProductRequest.
func (r ProductRequest) Validate() map[string]string {
	errs := make(map[string]string)

	if strings.TrimSpace(r.ProductKey) == "" {
		errs["productKey"] = "must not be blank"
	} else if utf8.RuneCountInString(r.ProductKey) > 64 {
		errs["productKey"] = "size must be between 0 and 64"
	}

	if strings.TrimSpace(r.Name) == "" {
		errs["name"] = "must not be blank"
	} else if utf8.RuneCountInString(r.Name) > 200 {
		errs["name"] = "size must be between 0 and 200"
	}

	if r.Category != nil && utf8.RuneCountInString(*r.Category) > 100 {
		errs["category"] = "size must be between 0 and 100"
	}

	if r.Price != nil && !r.Price.GreaterThan(decimal.Zero) {
		errs["price"] = "price must be greater than 0"
	}

	if len(errs) == 0 {
		return nil
	}
	return errs
}

// BulkLookupRequest is the payload for POST /api/products/bulk.
type BulkLookupRequest struct {
	ProductKeys []string `json:"productKeys"`
}

// PageResponse matches Spring's custom PageResponse record.
type PageResponse[T any] struct {
	Content       []T   `json:"content"`
	Page          int   `json:"page"`
	Size          int   `json:"size"`
	TotalElements int64 `json:"totalElements"`
	TotalPages    int   `json:"totalPages"`
}

func NewPageResponse[T any](content []T, page, size int, totalElements int64) PageResponse[T] {
	if content == nil {
		content = []T{}
	}
	totalPages := 0
	if size > 0 && totalElements > 0 {
		totalPages = int((totalElements + int64(size) - 1) / int64(size))
	}
	return PageResponse[T]{
		Content:       content,
		Page:          page,
		Size:          size,
		TotalElements: totalElements,
		TotalPages:    totalPages,
	}
}

// ReindexResponse is the response for POST /api/products/reindex.
type ReindexResponse struct {
	Queued int64 `json:"queued"`
}

// ProductUpdated matches docs/go-port-contracts.md Section 4.4 verbatim.
// No omitempty so null fields serialize explicitly as JSON null.
type ProductUpdated struct {
	ProductKey  string           `json:"productKey"`
	ProductID   int64            `json:"productId"`
	Name        string           `json:"name"`
	Category    *string          `json:"category"`
	CategoryPt  *string          `json:"categoryPt"`
	Price       *decimal.Decimal `json:"price"`
	WeightGrams *int             `json:"weightGrams"`
	PhotosQty   *int             `json:"photosQty"`
	Active      bool             `json:"active"`
	OccurredAt  time.Time        `json:"occurredAt"`
}

func ProductUpdatedFromModel(p model.Product, occurredAt time.Time) ProductUpdated {
	return ProductUpdated{
		ProductKey:  p.ProductKey,
		ProductID:   p.ID,
		Name:        p.Name,
		Category:    p.Category,
		CategoryPt:  p.CategoryKey,
		Price:       p.Price,
		WeightGrams: p.WeightGrams,
		PhotosQty:   p.PhotosQty,
		Active:      p.Active,
		OccurredAt:  occurredAt.UTC(),
	}
}
