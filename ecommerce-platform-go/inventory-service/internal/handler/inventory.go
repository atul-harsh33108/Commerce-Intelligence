package handler

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/ecommerce/inventory-service/internal/service"
	"github.com/gin-gonic/gin"
)

type InventoryHandler struct {
	svc    *service.InventoryService
	logger *slog.Logger
}

func NewInventoryHandler(svc *service.InventoryService, logger *slog.Logger) *InventoryHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &InventoryHandler{svc: svc, logger: logger}
}

// GetStock handles GET /api/inventory/:productKey.
func (h *InventoryHandler) GetStock(c *gin.Context) {
	productKey := strings.TrimSpace(c.Param("productKey"))
	if productKey == "" {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "productKey is required.", c.Request.URL.Path))
		return
	}
	resp, err := h.svc.GetStock(c.Request.Context(), productKey)
	if err != nil {
		if errors.Is(err, service.ErrNotFound) {
			c.JSON(http.StatusNotFound, dto.NewErrorResponse(
				http.StatusNotFound,
				"Not Found",
				fmt.Sprintf("No stock record for %s", productKey),
				c.Request.URL.Path,
			))
			return
		}
		h.logger.Error("get stock failed", "productKey", productKey, "err", err)
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Failed to fetch stock.", c.Request.URL.Path))
		return
	}
	c.JSON(http.StatusOK, resp)
}

// GetStockBatch handles GET /api/inventory?productKeys=...
// Accepts BOTH repeated (?productKeys=a&productKeys=b) AND comma-separated (?productKeys=a,b).
func (h *InventoryHandler) GetStockBatch(c *gin.Context) {
	rawVals := c.QueryArray("productKeys")
	keys := parseProductKeys(rawVals)
	if len(keys) == 0 {
		c.JSON(http.StatusOK, []dto.StockResponse{})
		return
	}
	resp, err := h.svc.GetStockBatch(c.Request.Context(), keys)
	if err != nil {
		h.logger.Error("get stock batch failed", "err", err)
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Failed to fetch stock.", c.Request.URL.Path))
		return
	}
	c.JSON(http.StatusOK, resp)
}

// Reserve handles POST /api/inventory/reserve.
func (h *InventoryHandler) Reserve(c *gin.Context) {
	var req dto.ReserveRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Malformed JSON request body.", c.Request.URL.Path))
		return
	}

	fieldErrs := validateReserveRequest(req)
	if len(fieldErrs) > 0 {
		c.JSON(http.StatusBadRequest, dto.NewValidationErrorResponse(c.Request.URL.Path, fieldErrs))
		return
	}

	linesReserved, err := h.svc.Reserve(c.Request.Context(), strings.TrimSpace(req.OrderKey), req.Lines)
	if err != nil {
		var insuff *service.InsufficientStockError
		if errors.As(err, &insuff) {
			resp := dto.NewErrorResponse(
				http.StatusConflict,
				"Conflict",
				insuff.Error(),
				c.Request.URL.Path,
			)
			resp.FieldErrors = map[string]string{
				"productKey": insuff.ProductKey,
				"requested":  strconv.Itoa(insuff.Requested),
				"available":  strconv.Itoa(insuff.Available),
			}
			c.JSON(http.StatusConflict, resp)
			return
		}
		if errors.Is(err, service.ErrOptimisticLockExhaust) {
			c.Header("Retry-After", "1")
			c.JSON(http.StatusServiceUnavailable, dto.NewErrorResponse(
				http.StatusServiceUnavailable,
				"Service Unavailable",
				"That product is being ordered concurrently. Retry shortly.",
				c.Request.URL.Path,
			))
			return
		}
		h.logger.Error("reserve stock failed", "orderKey", req.OrderKey, "err", err)
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Failed to reserve stock.", c.Request.URL.Path))
		return
	}

	c.JSON(http.StatusOK, dto.ReservationResponse{
		OrderKey:      strings.TrimSpace(req.OrderKey),
		LinesReserved: linesReserved,
	})
}

// Release handles POST /api/inventory/release/:orderKey.
func (h *InventoryHandler) Release(c *gin.Context) {
	orderKey := strings.TrimSpace(c.Param("orderKey"))
	if orderKey == "" {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "orderKey is required.", c.Request.URL.Path))
		return
	}
	released, err := h.svc.Release(c.Request.Context(), orderKey)
	if err != nil {
		h.logger.Error("release stock failed", "orderKey", orderKey, "err", err)
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Failed to release stock.", c.Request.URL.Path))
		return
	}
	c.JSON(http.StatusOK, dto.ReservationResponse{
		OrderKey:      orderKey,
		LinesReserved: released,
	})
}

// Confirm handles POST /api/inventory/confirm/:orderKey.
func (h *InventoryHandler) Confirm(c *gin.Context) {
	orderKey := strings.TrimSpace(c.Param("orderKey"))
	if orderKey == "" {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "orderKey is required.", c.Request.URL.Path))
		return
	}
	confirmed, err := h.svc.Confirm(c.Request.Context(), orderKey)
	if err != nil {
		h.logger.Error("confirm stock failed", "orderKey", orderKey, "err", err)
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Failed to confirm stock.", c.Request.URL.Path))
		return
	}
	c.JSON(http.StatusOK, dto.ReservationResponse{
		OrderKey:      orderKey,
		LinesReserved: confirmed,
	})
}

func validateReserveRequest(req dto.ReserveRequest) map[string]string {
	errs := map[string]string{}
	if strings.TrimSpace(req.OrderKey) == "" {
		errs["orderKey"] = "orderKey must not be blank"
	}
	if len(req.Lines) == 0 {
		errs["lines"] = "lines must not be empty"
	} else {
		for i, line := range req.Lines {
			if strings.TrimSpace(line.ProductKey) == "" {
				errs[fmt.Sprintf("lines[%d].productKey", i)] = "productKey must not be blank"
			}
			if line.Quantity < 1 {
				errs[fmt.Sprintf("lines[%d].quantity", i)] = "quantity must be at least 1"
			}
		}
	}
	return errs
}

func parseProductKeys(rawValues []string) []string {
	seen := make(map[string]struct{}, len(rawValues))
	out := make([]string, 0, len(rawValues))
	for _, raw := range rawValues {
		for _, part := range strings.Split(raw, ",") {
			key := strings.TrimSpace(part)
			if key == "" {
				continue
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, key)
		}
	}
	return out
}
