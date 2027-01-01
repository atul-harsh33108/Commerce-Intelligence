package handler

import (
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/ecommerce/catalog-service/internal/repository"
	"github.com/ecommerce/catalog-service/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
)

// ProductHandler serves /api/products and /api/categories.
type ProductHandler struct {
	svc    *service.ProductService
	logger *slog.Logger
}

func NewProductHandler(svc *service.ProductService, logger *slog.Logger) *ProductHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &ProductHandler{svc: svc, logger: logger}
}

func (h *ProductHandler) GetByID(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil {
		writeError(c, http.StatusBadRequest, "Bad Request", "Invalid product id.")
		return
	}
	resp, err := h.svc.GetByID(c.Request.Context(), id)
	if err != nil {
		handleServiceError(c, err, fmt.Sprintf("No product with id %d", id), h.logger)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *ProductHandler) GetByKey(c *gin.Context) {
	key := c.Param("productKey")
	resp, err := h.svc.GetByKey(c.Request.Context(), key)
	if err != nil {
		handleServiceError(c, err, fmt.Sprintf("No product with key %s", key), h.logger)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *ProductHandler) Bulk(c *gin.Context) {
	var req dto.BulkLookupRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "Bad Request", "Invalid request body.")
		return
	}
	resp, err := h.svc.GetByKeys(c.Request.Context(), req.ProductKeys)
	if err != nil {
		handleServiceError(c, err, "", h.logger)
		return
	}
	if resp == nil {
		resp = []dto.ProductResponse{}
	}
	c.JSON(http.StatusOK, resp)
}

func (h *ProductHandler) Browse(c *gin.Context) {
	var category *string
	if raw := c.Query("category"); raw != "" {
		category = &raw
	}

	var maxPrice *decimal.Decimal
	if raw := strings.TrimSpace(c.Query("maxPrice")); raw != "" {
		d, err := decimal.NewFromString(raw)
		if err != nil {
			writeError(c, http.StatusBadRequest, "Bad Request", "Invalid maxPrice parameter.")
			return
		}
		maxPrice = &d
	}

	page := 0
	if raw := strings.TrimSpace(c.Query("page")); raw != "" {
		if p, err := strconv.Atoi(raw); err == nil && p >= 0 {
			page = p
		}
	}

	size := 20
	if raw := strings.TrimSpace(c.Query("size")); raw != "" {
		if s, err := strconv.Atoi(raw); err == nil && s > 0 {
			if s > 2000 {
				s = 2000
			}
			size = s
		}
	}

	sorts := parseSortParams(c.QueryArray("sort"))
	resp, err := h.svc.Browse(c.Request.Context(), category, maxPrice, page, size, sorts)
	if err != nil {
		handleServiceError(c, err, "", h.logger)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func parseSortParams(raw []string) []repository.SortSpec {
	if len(raw) == 0 {
		return []repository.SortSpec{{Field: "id", Desc: false}}
	}
	var out []repository.SortSpec
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		field, dir, hasDir := strings.Cut(entry, ",")
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		desc := hasDir && strings.EqualFold(strings.TrimSpace(dir), "desc")
		out = append(out, repository.SortSpec{Field: field, Desc: desc})
	}
	if len(out) == 0 {
		return []repository.SortSpec{{Field: "id", Desc: false}}
	}
	return out
}

func (h *ProductHandler) Categories(c *gin.Context) {
	cats, err := h.svc.Categories(c.Request.Context())
	if err != nil {
		handleServiceError(c, err, "", h.logger)
		return
	}
	if cats == nil {
		cats = []string{}
	}
	c.JSON(http.StatusOK, cats)
}

func (h *ProductHandler) Create(c *gin.Context) {
	var req dto.ProductRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "Bad Request", "Invalid request body.")
		return
	}
	if fieldErrs := req.Validate(); fieldErrs != nil {
		c.JSON(http.StatusBadRequest, dto.NewValidationErrorResponse(c.Request.URL.Path, fieldErrs))
		return
	}
	created, err := h.svc.Create(c.Request.Context(), req)
	if err != nil {
		handleServiceError(c, err, "", h.logger)
		return
	}
	c.Header("Location", fmt.Sprintf("/api/products/%d", created.ID))
	c.JSON(http.StatusCreated, created)
}

func (h *ProductHandler) Update(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil {
		writeError(c, http.StatusBadRequest, "Bad Request", "Invalid product id.")
		return
	}
	var req dto.ProductRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeError(c, http.StatusBadRequest, "Bad Request", "Invalid request body.")
		return
	}
	if fieldErrs := req.Validate(); fieldErrs != nil {
		c.JSON(http.StatusBadRequest, dto.NewValidationErrorResponse(c.Request.URL.Path, fieldErrs))
		return
	}
	updated, err := h.svc.Update(c.Request.Context(), id, req)
	if err != nil {
		handleServiceError(c, err, fmt.Sprintf("No product with id %d", id), h.logger)
		return
	}
	c.JSON(http.StatusOK, updated)
}

func (h *ProductHandler) Delete(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil {
		writeError(c, http.StatusBadRequest, "Bad Request", "Invalid product id.")
		return
	}
	if err := h.svc.Delete(c.Request.Context(), id); err != nil {
		handleServiceError(c, err, fmt.Sprintf("No product with id %d", id), h.logger)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *ProductHandler) Reindex(c *gin.Context) {
	batchSize := 500
	if raw := strings.TrimSpace(c.Query("batchSize")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			batchSize = n
		}
	}
	if batchSize < 1 {
		batchSize = 1
	} else if batchSize > 2000 {
		batchSize = 2000
	}
	queued, err := h.svc.ReindexAll(c.Request.Context(), batchSize)
	if err != nil {
		handleServiceError(c, err, "", h.logger)
		return
	}
	c.JSON(http.StatusOK, dto.ReindexResponse{Queued: queued})
}
