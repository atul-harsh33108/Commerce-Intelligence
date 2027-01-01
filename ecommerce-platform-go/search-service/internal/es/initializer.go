package es

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	elasticsearch "github.com/elastic/go-elasticsearch/v8"
)

//go:embed product-settings.json
var productSettingsJSON []byte

// ProductMappingsJSON defines the exact explicit mapping for the `products` index.
const ProductMappingsJSON = `{
  "properties": {
    "productKey": { "type": "keyword" },
    "productId": { "type": "long" },
    "name": { "type": "text", "analyzer": "product_analyzer" },
    "category": { "type": "text", "analyzer": "product_analyzer", "fields": { "keyword": { "type": "keyword" } } },
    "categoryPt": { "type": "text", "analyzer": "product_analyzer", "fields": { "keyword": { "type": "keyword" } } },
    "searchText": { "type": "text", "analyzer": "product_analyzer" },
    "price": { "type": "scaled_float", "scaling_factor": 100 },
    "weightGrams": { "type": "integer" },
    "photosQty": { "type": "integer" },
    "active": { "type": "boolean" },
    "indexedAt": { "type": "date", "format": "uuuu-MM-dd'T'HH:mm:ss.SSSXXX" }
  }
}`

// BuildCreateIndexBody combines embedded product-settings.json and ProductMappingsJSON
// into a single PUT /{indexName} request payload.
func BuildCreateIndexBody() ([]byte, error) {
	payload := struct {
		Settings json.RawMessage `json:"settings"`
		Mappings json.RawMessage `json:"mappings"`
	}{
		Settings: json.RawMessage(bytes.TrimSpace(productSettingsJSON)),
		Mappings: json.RawMessage(strings.TrimSpace(ProductMappingsJSON)),
	}
	return json.Marshal(payload)
}

// EmbeddedSettings returns a copy of the embedded product-settings.json bytes.
func EmbeddedSettings() []byte {
	out := make([]byte, len(productSettingsJSON))
	copy(out, productSettingsJSON)
	return out
}

// IndexInitializer ensures the Elasticsearch index exists with the expected settings and mapping.
type IndexInitializer struct {
	client *elasticsearch.Client
	logger *slog.Logger
}

// NewIndexInitializer constructs an IndexInitializer.
func NewIndexInitializer(client *elasticsearch.Client, logger *slog.Logger) *IndexInitializer {
	if logger == nil {
		logger = slog.Default()
	}
	return &IndexInitializer{
		client: client,
		logger: logger,
	}
}

// EnsureIndex verifies or creates indexName:
//   - If index exists and recreate is true: deletes it first (with WARN log).
//   - If index exists and recreate is false: fetches settings and verifies "product_analyzer"
//     is present (INFO if present, ERROR if missing); never drops or alters an existing index.
//   - If index does not exist: creates it with combined settings + mappings in ONE PUT request.
func (i *IndexInitializer) EnsureIndex(ctx context.Context, indexName string, recreate bool) error {
	exists, err := i.indexExists(ctx, indexName)
	if err != nil {
		return fmt.Errorf("check index %q existence: %w", indexName, err)
	}

	if exists && recreate {
		i.logger.Warn("app.search.recreate-index-on-start=true - DELETING index", "index", indexName)
		delRes, err := i.client.Indices.Delete(
			[]string{indexName},
			i.client.Indices.Delete.WithContext(ctx),
		)
		if err != nil {
			return fmt.Errorf("delete index %q: %w", indexName, err)
		}
		body, _ := io.ReadAll(delRes.Body)
		delRes.Body.Close()
		if delRes.IsError() && delRes.StatusCode != http.StatusNotFound {
			return fmt.Errorf("delete index %q HTTP %d: %s", indexName, delRes.StatusCode, string(body))
		}
		exists = false
	}

	if exists {
		setRes, err := i.client.Indices.GetSettings(
			i.client.Indices.GetSettings.WithIndex(indexName),
			i.client.Indices.GetSettings.WithContext(ctx),
		)
		if err != nil {
			return fmt.Errorf("get settings for index %q: %w", indexName, err)
		}
		body, readErr := io.ReadAll(setRes.Body)
		setRes.Body.Close()
		if readErr != nil {
			return fmt.Errorf("read settings for index %q: %w", indexName, readErr)
		}
		if setRes.IsError() {
			return fmt.Errorf("get settings for index %q HTTP %d: %s", indexName, setRes.StatusCode, string(body))
		}
		if strings.Contains(string(body), "product_analyzer") {
			i.logger.Info("index present with expected analyzer", "index", indexName, "analyzer", "product_analyzer")
		} else {
			i.logger.Error("index EXISTS BUT WAS NOT CREATED FROM THIS MAPPING - missing product_analyzer; multi-word category queries will silently fail. Delete the index, restart, and re-run POST /api/products/reindex.",
				"index", indexName)
		}
		return nil
	}

	body, err := BuildCreateIndexBody()
	if err != nil {
		return fmt.Errorf("build create-index payload: %w", err)
	}
	createRes, err := i.client.Indices.Create(
		indexName,
		i.client.Indices.Create.WithBody(bytes.NewReader(body)),
		i.client.Indices.Create.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("create index %q: %w", indexName, err)
	}
	respBody, _ := io.ReadAll(createRes.Body)
	createRes.Body.Close()
	if createRes.IsError() {
		return fmt.Errorf("create index %q HTTP %d: %s", indexName, createRes.StatusCode, string(respBody))
	}

	i.logger.Info("created index with analyser and explicit mapping", "index", indexName)
	return nil
}

func (i *IndexInitializer) indexExists(ctx context.Context, indexName string) (bool, error) {
	res, err := i.client.Indices.Exists(
		[]string{indexName},
		i.client.Indices.Exists.WithContext(ctx),
	)
	if err != nil {
		return false, err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)

	switch res.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("unexpected status HTTP %d checking index existence", res.StatusCode)
	}
}
