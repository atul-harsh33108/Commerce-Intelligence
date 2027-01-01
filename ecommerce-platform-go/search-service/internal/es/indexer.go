package es

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	elasticsearch "github.com/elastic/go-elasticsearch/v8"
	"github.com/shopspring/decimal"
)

// IndexedAtLayout matches the ES date mapping pattern uuuu-MM-dd'T'HH:mm:ss.SSSXXX.
const IndexedAtLayout = "2006-01-02T15:04:05.000Z"

// ErrInvalidEvent signals a non-retryable product event payload error.
var ErrInvalidEvent = errors.New("invalid product event")

// ProductUpdated is search-service's bounded-context copy of the Kafka event.
// Unknown fields from catalog-service are ignored automatically.
type ProductUpdated struct {
	ProductKey  string           `json:"productKey"`
	ProductID   *int64           `json:"productId"`
	Name        *string          `json:"name"`
	Category    *string          `json:"category"`
	CategoryPt  *string          `json:"categoryPt"`
	Price       *decimal.Decimal `json:"price"`
	WeightGrams *int             `json:"weightGrams"`
	PhotosQty   *int             `json:"photosQty"`
	Active      bool             `json:"active"`
	OccurredAt  *string          `json:"occurredAt"`
}

// ProductDocument is the Elasticsearch document written to `_doc/{productKey}`.
// No omitempty so nullable fields serialize explicitly as null.
type ProductDocument struct {
	ProductKey  string           `json:"productKey"`
	ProductID   *int64           `json:"productId"`
	Name        *string          `json:"name"`
	Category    *string          `json:"category"`
	CategoryPt  *string          `json:"categoryPt"`
	SearchText  string           `json:"searchText"`
	Price       *decimal.Decimal `json:"price"`
	WeightGrams *int             `json:"weightGrams"`
	PhotosQty   *int             `json:"photosQty"`
	Active      bool             `json:"active"`
	IndexedAt   string           `json:"indexedAt"`
}

// BuildSearchText joins non-nil, non-blank values of [name, category, categoryPt] with " ".
// Underscores are intentionally preserved; product_analyzer splits them via char_filter.
func BuildSearchText(name, category, categoryPt *string) string {
	parts := make([]string, 0, 3)
	for _, s := range []*string{name, category, categoryPt} {
		if s != nil && strings.TrimSpace(*s) != "" {
			parts = append(parts, *s)
		}
	}
	return strings.Join(parts, " ")
}

// ToDocument converts a ProductUpdated event into a ProductDocument ready for ES indexing.
func ToDocument(e ProductUpdated, now time.Time) (ProductDocument, error) {
	if strings.TrimSpace(e.ProductKey) == "" {
		return ProductDocument{}, fmt.Errorf("%w: productKey must not be blank", ErrInvalidEvent)
	}
	return ProductDocument{
		ProductKey:  e.ProductKey,
		ProductID:   e.ProductID,
		Name:        e.Name,
		Category:    e.Category,
		CategoryPt:  e.CategoryPt,
		SearchText:  BuildSearchText(e.Name, e.Category, e.CategoryPt),
		Price:       e.Price,
		WeightGrams: e.WeightGrams,
		PhotosQty:   e.PhotosQty,
		Active:      e.Active,
		IndexedAt:   now.UTC().Format(IndexedAtLayout),
	}, nil
}

// ProductIndexer upserts ProductUpdated events into Elasticsearch.
type ProductIndexer struct {
	client *elasticsearch.Client
	logger *slog.Logger
	nowFn  func() time.Time
}

// NewProductIndexer constructs a ProductIndexer.
func NewProductIndexer(client *elasticsearch.Client, logger *slog.Logger) *ProductIndexer {
	if logger == nil {
		logger = slog.Default()
	}
	return &ProductIndexer{
		client: client,
		logger: logger,
		nowFn:  time.Now,
	}
}

// Index upserts `_doc/{productKey}` in indexName.
// Documents with active=false are NEVER deleted; they are indexed with active=false.
func (p *ProductIndexer) Index(ctx context.Context, indexName string, event ProductUpdated) error {
	doc, err := ToDocument(event, p.nowFn())
	if err != nil {
		return err
	}

	body, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal product document %q: %w", doc.ProductKey, err)
	}

	res, err := p.client.Index(
		indexName,
		bytes.NewReader(body),
		p.client.Index.WithDocumentID(doc.ProductKey),
		p.client.Index.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("index product %q: %w", doc.ProductKey, err)
	}
	defer res.Body.Close()
	respBody, _ := io.ReadAll(res.Body)
	if res.IsError() {
		return fmt.Errorf("index product %q HTTP %d: %s", doc.ProductKey, res.StatusCode, string(respBody))
	}

	p.logger.Debug("indexed product", "index", indexName, "productKey", doc.ProductKey, "active", doc.Active)
	return nil
}
