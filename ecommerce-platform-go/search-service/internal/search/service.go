package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strings"

	elasticsearch "github.com/elastic/go-elasticsearch/v8"
	"github.com/shopspring/decimal"
)

// ErrUnavailable indicates Elasticsearch could not be reached or timed out.
var ErrUnavailable = errors.New("elasticsearch unavailable")

// SearchParams holds normalized parameters for GET /api/search.
type SearchParams struct {
	Query           *string
	Category        string
	MaxPrice        *decimal.Decimal
	IncludeInactive bool
	Page            int
	Size            int
}

// SearchHit matches docs/go-port-contracts.md Section 5.2.
// No omitempty so nullable fields serialize explicitly as null.
type SearchHit struct {
	ProductKey string           `json:"productKey"`
	ProductID  *int64           `json:"productId"`
	Name       *string          `json:"name"`
	Category   *string          `json:"category"`
	CategoryPt *string          `json:"categoryPt"`
	Price      *decimal.Decimal `json:"price"`
	Active     bool             `json:"active"`
	Score      float32          `json:"score"`
}

// Facet represents one category aggregation bucket.
type Facet struct {
	Value string `json:"value"`
	Count int64  `json:"count"`
}

// SearchResponse matches docs/go-port-contracts.md Section 5.2.
// No omitempty so query=null is serialized explicitly.
type SearchResponse struct {
	Query      *string     `json:"query"`
	Results    []SearchHit `json:"results"`
	Categories []Facet     `json:"categories"`
	TotalHits  int64       `json:"totalHits"`
	Page       int         `json:"page"`
	Size       int         `json:"size"`
	TotalPages int         `json:"totalPages"`
}

// IndexStatus matches GET /api/search/status.
type IndexStatus struct {
	Documents int64  `json:"documents"`
	Index     string `json:"index"`
}

// Service executes search, suggestion, and count queries against Elasticsearch.
type Service struct {
	client    *elasticsearch.Client
	indexName string
	facetSize int
}

// NewService constructs a search Service.
func NewService(client *elasticsearch.Client, indexName string, facetSize int) *Service {
	if indexName == "" {
		indexName = "products"
	}
	if facetSize <= 0 {
		facetSize = 25
	}
	return &Service{
		client:    client,
		indexName: indexName,
		facetSize: facetSize,
	}
}

// BuildSearchQuery builds the exact Elasticsearch DSL for GET /api/search.
func BuildSearchQuery(p SearchParams, facetSize int) map[string]any {
	if facetSize <= 0 {
		facetSize = 25
	}
	page := p.Page
	if page < 0 {
		page = 0
	}
	size := p.Size
	if size < 1 {
		size = 1
	} else if size > 100 {
		size = 100
	}

	var mustClause map[string]any
	qStr := ""
	if p.Query != nil {
		qStr = *p.Query
	}
	if strings.TrimSpace(qStr) == "" {
		mustClause = map[string]any{"match_all": map[string]any{}}
	} else {
		mustClause = map[string]any{
			"multi_match": map[string]any{
				"query":         qStr,
				"fields":        []string{"category^3", "name^2", "categoryPt", "searchText"},
				"type":          "best_fields",
				"fuzziness":     "AUTO",
				"prefix_length": 1,
				"operator":      "or",
			},
		}
	}

	filters := make([]map[string]any, 0, 3)
	if strings.TrimSpace(p.Category) != "" {
		filters = append(filters, map[string]any{
			"term": map[string]any{
				"category.keyword": p.Category,
			},
		})
	}
	if p.MaxPrice != nil {
		filters = append(filters, map[string]any{
			"range": map[string]any{
				"price": map[string]any{
					"lte": *p.MaxPrice,
				},
			},
		})
	}
	if !p.IncludeInactive {
		filters = append(filters, map[string]any{
			"term": map[string]any{
				"active": true,
			},
		})
	}

	return map[string]any{
		"from":             page * size,
		"size":             size,
		"track_total_hits": true,
		"query": map[string]any{
			"bool": map[string]any{
				"must":   []map[string]any{mustClause},
				"filter": filters,
			},
		},
		"aggs": map[string]any{
			"categories": map[string]any{
				"terms": map[string]any{
					"field": "category.keyword",
					"size":  facetSize,
				},
			},
		},
	}
}

// BuildSuggestQuery builds the exact Elasticsearch DSL for GET /api/search/suggest.
// No active filter is applied.
func BuildSuggestQuery(partial string, limit int) map[string]any {
	if limit < 1 {
		limit = 1
	} else if limit > 50 {
		limit = 50
	}

	var q map[string]any
	if strings.TrimSpace(partial) == "" {
		q = map[string]any{"match_all": map[string]any{}}
	} else {
		q = map[string]any{
			"multi_match": map[string]any{
				"query":         partial,
				"fields":        []string{"category", "categoryPt"},
				"fuzziness":     "AUTO",
				"prefix_length": 1,
			},
		}
	}

	return map[string]any{
		"size":  0,
		"query": q,
		"aggs": map[string]any{
			"categories": map[string]any{
				"terms": map[string]any{
					"field": "category.keyword",
					"size":  limit,
				},
			},
		},
	}
}

type esSearchResponse struct {
	Hits struct {
		Total struct {
			Value int64 `json:"value"`
		} `json:"total"`
		Hits []struct {
			Score  *float32 `json:"_score"`
			Source struct {
				ProductKey string           `json:"productKey"`
				ProductID  *int64           `json:"productId"`
				Name       *string          `json:"name"`
				Category   *string          `json:"category"`
				CategoryPt *string          `json:"categoryPt"`
				Price      *decimal.Decimal `json:"price"`
				Active     bool             `json:"active"`
			} `json:"_source"`
		} `json:"hits"`
	} `json:"hits"`
	Aggregations struct {
		Categories struct {
			Buckets []struct {
				Key      string `json:"key"`
				DocCount int64  `json:"doc_count"`
			} `json:"buckets"`
		} `json:"categories"`
	} `json:"aggregations"`
}

// Search executes full-text product search with category facets.
func (s *Service) Search(ctx context.Context, p SearchParams) (SearchResponse, error) {
	if s.client == nil {
		return SearchResponse{}, fmt.Errorf("%w: client not configured", ErrUnavailable)
	}
	page := p.Page
	if page < 0 {
		page = 0
	}
	size := p.Size
	if size < 1 {
		size = 1
	} else if size > 100 {
		size = 100
	}
	p.Page = page
	p.Size = size

	dsl := BuildSearchQuery(p, s.facetSize)
	body, err := json.Marshal(dsl)
	if err != nil {
		return SearchResponse{}, fmt.Errorf("marshal search query: %w", err)
	}

	res, err := s.client.Search(
		s.client.Search.WithContext(ctx),
		s.client.Search.WithIndex(s.indexName),
		s.client.Search.WithBody(bytes.NewReader(body)),
	)
	if err != nil {
		return SearchResponse{}, classifyESError(err)
	}
	defer res.Body.Close()

	respBody, err := io.ReadAll(res.Body)
	if err != nil {
		return SearchResponse{}, classifyESError(err)
	}
	if res.IsError() {
		return SearchResponse{}, classifyESStatus(res.StatusCode, respBody)
	}

	var esResp esSearchResponse
	if err := json.Unmarshal(respBody, &esResp); err != nil {
		return SearchResponse{}, fmt.Errorf("decode search response: %w", err)
	}

	results := make([]SearchHit, 0, len(esResp.Hits.Hits))
	for _, h := range esResp.Hits.Hits {
		var score float32
		if h.Score != nil {
			score = *h.Score
		}
		results = append(results, SearchHit{
			ProductKey: h.Source.ProductKey,
			ProductID:  h.Source.ProductID,
			Name:       h.Source.Name,
			Category:   h.Source.Category,
			CategoryPt: h.Source.CategoryPt,
			Price:      h.Source.Price,
			Active:     h.Source.Active,
			Score:      score,
		})
	}

	facets := make([]Facet, 0, len(esResp.Aggregations.Categories.Buckets))
	for _, b := range esResp.Aggregations.Categories.Buckets {
		facets = append(facets, Facet{
			Value: b.Key,
			Count: b.DocCount,
		})
	}

	totalHits := esResp.Hits.Total.Value
	totalPages := int(math.Ceil(float64(totalHits) / float64(size)))

	return SearchResponse{
		Query:      p.Query,
		Results:    results,
		Categories: facets,
		TotalHits:  totalHits,
		Page:       page,
		Size:       size,
		TotalPages: totalPages,
	}, nil
}

// SuggestCategories returns matching category names from a terms aggregation (no active filter).
func (s *Service) SuggestCategories(ctx context.Context, partial string, limit int) ([]string, error) {
	if s.client == nil {
		return nil, fmt.Errorf("%w: client not configured", ErrUnavailable)
	}
	if limit < 1 {
		limit = 1
	} else if limit > 50 {
		limit = 50
	}

	dsl := BuildSuggestQuery(partial, limit)
	body, err := json.Marshal(dsl)
	if err != nil {
		return nil, fmt.Errorf("marshal suggest query: %w", err)
	}

	res, err := s.client.Search(
		s.client.Search.WithContext(ctx),
		s.client.Search.WithIndex(s.indexName),
		s.client.Search.WithBody(bytes.NewReader(body)),
	)
	if err != nil {
		return nil, classifyESError(err)
	}
	defer res.Body.Close()

	respBody, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, classifyESError(err)
	}
	if res.IsError() {
		return nil, classifyESStatus(res.StatusCode, respBody)
	}

	var esResp esSearchResponse
	if err := json.Unmarshal(respBody, &esResp); err != nil {
		return nil, fmt.Errorf("decode suggest response: %w", err)
	}

	suggestions := make([]string, 0, len(esResp.Aggregations.Categories.Buckets))
	for _, b := range esResp.Aggregations.Categories.Buckets {
		suggestions = append(suggestions, b.Key)
	}
	return suggestions, nil
}

// DocumentCount returns the total number of indexed documents using _count with match_all.
func (s *Service) DocumentCount(ctx context.Context) (int64, error) {
	if s.client == nil {
		return 0, fmt.Errorf("%w: client not configured", ErrUnavailable)
	}
	body := []byte(`{"query":{"match_all":{}}}`)
	res, err := s.client.Count(
		s.client.Count.WithContext(ctx),
		s.client.Count.WithIndex(s.indexName),
		s.client.Count.WithBody(bytes.NewReader(body)),
	)
	if err != nil {
		return 0, classifyESError(err)
	}
	defer res.Body.Close()

	respBody, err := io.ReadAll(res.Body)
	if err != nil {
		return 0, classifyESError(err)
	}
	if res.IsError() {
		return 0, classifyESStatus(res.StatusCode, respBody)
	}

	var countResp struct {
		Count int64 `json:"count"`
	}
	if err := json.Unmarshal(respBody, &countResp); err != nil {
		return 0, fmt.Errorf("decode count response: %w", err)
	}
	return countResp.Count, nil
}

func classifyESError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return fmt.Errorf("%w: %v", ErrUnavailable, err)
}

func classifyESStatus(code int, body []byte) error {
	if code == http.StatusBadGateway || code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout {
		return fmt.Errorf("%w: HTTP %d: %s", ErrUnavailable, code, strings.TrimSpace(string(body)))
	}
	return fmt.Errorf("elasticsearch HTTP %d: %s", code, strings.TrimSpace(string(body)))
}
