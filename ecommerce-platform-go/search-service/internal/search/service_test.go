package search

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/search-service/internal/es"
	"github.com/shopspring/decimal"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

func strPtr(s string) *string { return &s }

func TestBuildSearchQueryBlankAndFull(t *testing.T) {
	// Blank query -> match_all, active filter true by default.
	dsl := BuildSearchQuery(SearchParams{
		Query:           nil,
		IncludeInactive: false,
		Page:            -5,
		Size:            200,
	}, 25)
	if dsl["from"] != 0 || dsl["size"] != 100 || dsl["track_total_hits"] != true {
		t.Errorf("unexpected paging/tracking: from=%v size=%v track=%v", dsl["from"], dsl["size"], dsl["track_total_hits"])
	}
	raw, err := json.Marshal(dsl)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	if !strings.Contains(s, `"match_all":{}`) {
		t.Errorf("expected match_all for blank query: %s", s)
	}
	if !strings.Contains(s, `"term":{"active":true}`) {
		t.Errorf("expected active:true filter: %s", s)
	}
	if !strings.Contains(s, `"field":"category.keyword","size":25`) {
		t.Errorf("expected categories terms agg with size 25: %s", s)
	}

	// Non-blank query + category + maxPrice + includeInactive=true.
	maxP := decimal.RequireFromString("20.50")
	dsl2 := BuildSearchQuery(SearchParams{
		Query:           strPtr("health beauty"),
		Category:        "health_beauty",
		MaxPrice:        &maxP,
		IncludeInactive: true,
		Page:            2,
		Size:            10,
	}, 25)
	if dsl2["from"] != 20 || dsl2["size"] != 10 {
		t.Errorf("unexpected from/size: %v / %v", dsl2["from"], dsl2["size"])
	}
	raw2, err := json.Marshal(dsl2)
	if err != nil {
		t.Fatal(err)
	}
	s2 := string(raw2)
	for _, want := range []string{
		`"multi_match"`,
		`"fields":["category^3","name^2","categoryPt","searchText"]`,
		`"type":"best_fields"`,
		`"fuzziness":"AUTO"`,
		`"prefix_length":1`,
		`"operator":"or"`,
		`"term":{"category.keyword":"health_beauty"}`,
		`"range":{"price":{"lte":20.5}}`,
	} {
		if !strings.Contains(s2, want) {
			t.Errorf("missing %s in DSL: %s", want, s2)
		}
	}
	if strings.Contains(s2, `"active":true`) {
		t.Errorf("includeInactive=true must omit active filter: %s", s2)
	}
}

func TestBuildSuggestQueryNoActiveFilter(t *testing.T) {
	dsl := BuildSuggestQuery("belez", 100)
	raw, err := json.Marshal(dsl)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	for _, want := range []string{
		`"size":0`,
		`"fields":["category","categoryPt"]`,
		`"fuzziness":"AUTO"`,
		`"prefix_length":1`,
		`"size":50`, // clamped
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in suggest DSL: %s", want, s)
		}
	}
	if strings.Contains(s, `"active"`) {
		t.Errorf("suggest query must NOT filter by active: %s", s)
	}
}

func TestSearchResponseNumericPriceAndExplicitNulls(t *testing.T) {
	price := decimal.RequireFromString("59.90")
	resp := SearchResponse{
		Query: nil,
		Results: []SearchHit{
			{
				ProductKey: "k1",
				ProductID:  nil,
				Name:       strPtr("Item"),
				Category:   nil,
				CategoryPt: nil,
				Price:      &price,
				Active:     true,
				Score:      1.5,
			},
		},
		Categories: []Facet{},
		TotalHits:  1,
		Page:       0,
		Size:       20,
		TotalPages: 1,
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	for _, want := range []string{
		`"query":null`,
		`"productId":null`,
		`"category":null`,
		`"categoryPt":null`,
		`"price":59.9`,
		`"categories":[]`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in SearchResponse JSON: %s", want, s)
		}
	}
}

func TestUnreachableESReturnsErrUnavailable(t *testing.T) {
	client, err := es.NewClient([]string{"http://127.0.0.1:19299"}, 200*time.Millisecond, 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(client, "products", 25)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := svc.Search(ctx, SearchParams{Page: 0, Size: 10}); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Search err = %v, want ErrUnavailable", err)
	}
	if _, err := svc.SuggestCategories(ctx, "health", 10); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Suggest err = %v, want ErrUnavailable", err)
	}
	if _, err := svc.DocumentCount(ctx); !errors.Is(err, ErrUnavailable) {
		t.Errorf("DocumentCount err = %v, want ErrUnavailable", err)
	}
}
