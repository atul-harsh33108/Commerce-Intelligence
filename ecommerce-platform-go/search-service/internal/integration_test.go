package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/search-service/internal/config"
	"github.com/ecommerce/search-service/internal/consumer"
	"github.com/ecommerce/search-service/internal/es"
	"github.com/ecommerce/search-service/internal/handler"
	"github.com/ecommerce/search-service/internal/search"
	"github.com/ecommerce/search-service/internal/security"
	"github.com/ecommerce/search-service/internal/telemetry"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

func strPtr(s string) *string { return &s }
func i64Ptr(v int64) *int64   { return &v }
func decPtr(s string) *decimal.Decimal {
	d := decimal.RequireFromString(s)
	return &d
}

func esReachable(uri string) bool {
	c := &http.Client{Timeout: 1 * time.Second}
	resp, err := c.Get(uri)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func kafkaReachable(addr string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	conn, err := kafka.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func TestElasticsearchIntegration(t *testing.T) {
	const esURI = "http://localhost:9200"
	if !esReachable(esURI) {
		t.Skipf("Elasticsearch not reachable at %s; skipping live ES integration test", esURI)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := es.NewClient([]string{esURI}, 2*time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	indexName := fmt.Sprintf("products_test_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = client.Indices.Delete([]string{indexName})
	})

	initr := es.NewIndexInitializer(client, nil)
	if err := initr.EnsureIndex(ctx, indexName, false); err != nil {
		t.Fatalf("EnsureIndex create: %v", err)
	}
	// Idempotent second call when recreate=false must not drop index.
	if err := initr.EnsureIndex(ctx, indexName, false); err != nil {
		t.Fatalf("EnsureIndex existing: %v", err)
	}

	// Verify product_analyzer: underscore splitting + accent folding.
	analyzeBody := []byte(`{"analyzer":"product_analyzer","text":"health_beauty beleza_saúde"}`)
	res, err := client.Indices.Analyze(
		client.Indices.Analyze.WithIndex(indexName),
		client.Indices.Analyze.WithBody(bytes.NewReader(analyzeBody)),
		client.Indices.Analyze.WithContext(ctx),
	)
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	rawAnalyze, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.IsError() {
		t.Fatalf("Analyze HTTP %d: %s", res.StatusCode, string(rawAnalyze))
	}
	var analyzed struct {
		Tokens []struct {
			Token string `json:"token"`
		} `json:"tokens"`
	}
	if err := json.Unmarshal(rawAnalyze, &analyzed); err != nil {
		t.Fatal(err)
	}
	gotTokens := make([]string, 0, len(analyzed.Tokens))
	for _, tok := range analyzed.Tokens {
		gotTokens = append(gotTokens, tok.Token)
	}
	wantTokens := []string{"health", "beauty", "beleza", "saude"}
	if strings.Join(gotTokens, ",") != strings.Join(wantTokens, ",") {
		t.Fatalf("product_analyzer tokens = %v, want %v", gotTokens, wantTokens)
	}

	// Index active & inactive products.
	indexer := es.NewProductIndexer(client, nil)
	events := []es.ProductUpdated{
		{ProductKey: "p1", ProductID: i64Ptr(1), Name: strPtr("health_beauty #1"), Category: strPtr("health_beauty"), CategoryPt: strPtr("beleza_saúde"), Price: decPtr("59.90"), Active: true},
		{ProductKey: "p2", ProductID: i64Ptr(2), Name: strPtr("computers_accessories #2"), Category: strPtr("computers_accessories"), CategoryPt: strPtr("informatica_acessorios"), Price: decPtr("199.00"), Active: true},
		{ProductKey: "p3", ProductID: i64Ptr(3), Name: strPtr("health_beauty #3"), Category: strPtr("health_beauty"), CategoryPt: strPtr("beleza_saúde"), Price: decPtr("15.00"), Active: false},
	}
	for _, ev := range events {
		if err := indexer.Index(ctx, indexName, ev); err != nil {
			t.Fatalf("Index %s: %v", ev.ProductKey, err)
		}
	}
	_, _ = client.Indices.Refresh(client.Indices.Refresh.WithIndex(indexName))

	cfg := config.DefaultConfig()
	cfg.JWT.Secret = "dev-only-signing-key-not-used-anywhere-else-0123456789"
	cfg.Search.IndexName = indexName
	mgr, _ := config.NewManager(cfg, nil)
	v, _ := security.NewJWTVerifier(cfg.JWT.Secret, "ecommerce")
	svc := search.NewService(client, indexName, 25)
	router := handler.NewRouter(handler.Options{
		Searcher:         svc,
		ConfigManager:    mgr,
		HealthCheck:      func(c context.Context) (es.HealthStatus, error) { return es.ClusterHealth(c, client) },
		Telemetry:        telemetry.New("search-service", "", nil),
		VerifierProvider: func() *security.JWTVerifier { return v },
	})

	// /api/search/status counts all 3 docs (including inactive).
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search/status", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"documents":3`) {
		t.Fatalf("status = %d %s", rr.Code, rr.Body.String())
	}

	// Fuzzy + multi-word Portuguese accent query hides inactive p3.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search?q=saude", nil))
	if rr.Code != 200 {
		t.Fatalf("search saude = %d %s", rr.Code, rr.Body.String())
	}
	var sr search.SearchResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &sr); err != nil {
		t.Fatal(err)
	}
	if sr.TotalHits != 1 || sr.Results[0].ProductKey != "p1" {
		t.Fatalf("expected only active p1 for 'saude', got %+v", sr)
	}
	if !strings.Contains(rr.Body.String(), `"price":59.9`) {
		t.Errorf("expected numeric price in response: %s", rr.Body.String())
	}

	// includeInactive=true reveals p3.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search?category=health_beauty&includeInactive=true&size=1", nil))
	if rr.Code != 200 {
		t.Fatalf("includeInactive = %d %s", rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &sr); err != nil {
		t.Fatal(err)
	}
	if sr.TotalHits != 2 || sr.TotalPages != 2 {
		t.Fatalf("expected totalHits=2 totalPages=2, got %+v", sr)
	}

	// maxPrice filter.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search?maxPrice=100", nil))
	if err := json.Unmarshal(rr.Body.Bytes(), &sr); err != nil {
		t.Fatal(err)
	}
	if sr.TotalHits != 1 || sr.Results[0].ProductKey != "p1" {
		t.Fatalf("expected only p1 <= 100, got %+v", sr)
	}

	// /api/search/suggest returns matching category without active filter.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search/suggest?q=computr", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"computers_accessories"`) {
		t.Fatalf("suggest = %d %s", rr.Code, rr.Body.String())
	}
}

func TestKafkaConsumerIntegration(t *testing.T) {
	const broker = "localhost:9092"
	const esURI = "http://localhost:9200"
	if !kafkaReachable(broker) || !esReachable(esURI) {
		t.Skipf("Kafka (%s) or Elasticsearch (%s) not reachable; skipping live Kafka integration test", broker, esURI)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	suffix := time.Now().UnixNano()
	topic := fmt.Sprintf("ecommerce.product.updated.test.%d", suffix)
	group := fmt.Sprintf("search-service-test-%d", suffix)
	dltTopic := consumer.DLTTopicName(topic, group)
	indexName := fmt.Sprintf("products_kafka_test_%d", suffix)

	if err := consumer.EnsureTopics(ctx, []string{broker}, topic, dltTopic); err != nil {
		t.Fatalf("EnsureTopics: %v", err)
	}

	client, err := es.NewClient([]string{esURI}, 2*time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = client.Indices.Delete([]string{indexName})
	})

	if err := es.NewIndexInitializer(client, nil).EnsureIndex(ctx, indexName, false); err != nil {
		t.Fatal(err)
	}

	cCtx, cCancel := context.WithCancel(ctx)
	cons := consumer.New(consumer.Options{
		Brokers:   []string{broker},
		Topic:     topic,
		GroupID:   group,
		IndexName: indexName,
		Indexer:   es.NewProductIndexer(client, nil),
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = cons.Run(cCtx)
	}()
	defer func() {
		cCancel()
		<-done
	}()

	writer := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	valid := `{"productKey":"k-valid","productId":9,"name":"health_beauty #9","category":"health_beauty","price":42.50,"active":true}`
	malformed := `{not-valid-json`
	if err := writer.WriteMessages(ctx,
		kafka.Message{Key: []byte("k-valid"), Value: []byte(valid)},
		kafka.Message{Key: []byte("k-bad"), Value: []byte(malformed)},
	); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}

	// Wait for valid doc to appear in ES.
	svc := search.NewService(client, indexName, 25)
	deadline := time.Now().Add(15 * time.Second)
	indexed := false
	for time.Now().Before(deadline) {
		_, _ = client.Indices.Refresh(client.Indices.Refresh.WithIndex(indexName))
		cnt, err := svc.DocumentCount(ctx)
		if err == nil && cnt >= 1 {
			indexed = true
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if !indexed {
		t.Fatalf("expected valid Kafka message to be indexed in %s", indexName)
	}

	// Verify malformed JSON landed in DLT.
	dltReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       dltTopic,
		GroupID:     fmt.Sprintf("dlt-verify-%d", suffix),
		StartOffset: kafka.FirstOffset,
	})
	defer dltReader.Close()

	dltMsg, err := dltReader.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("ReadMessage from DLT %s: %v", dltTopic, err)
	}
	if string(dltMsg.Value) != malformed {
		t.Errorf("DLT value = %q, want %q", string(dltMsg.Value), malformed)
	}
}
