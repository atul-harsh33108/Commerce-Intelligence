package handler

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/ecommerce/order-service/internal/client"
	"github.com/ecommerce/order-service/internal/dto"
	"github.com/ecommerce/order-service/internal/security"
	"github.com/ecommerce/order-service/internal/service"
	"github.com/gin-gonic/gin"
)

type OrderHandler struct {
	svc *service.OrderService
}

func NewOrderHandler(svc *service.OrderService) *OrderHandler {
	return &OrderHandler{svc: svc}
}

// Place handles POST /api/orders (USER, ADMIN).
func (h *OrderHandler) Place(c *gin.Context) {
	caller, ok := security.GetClaims(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, dto.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized, c.Request.URL.Path))
		return
	}

	var req dto.PlaceOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Malformed JSON request body.", c.Request.URL.Path))
		return
	}

	ctx := c.Request.Context()
	if rawAuth, exists := c.Get(security.RawAuthHeaderKey); exists {
		if s, ok := rawAuth.(string); ok {
			ctx = client.WithAuthorization(ctx, s)
		}
	}

	resp, err := h.svc.Place(ctx, req, caller)
	if err != nil {
		writeServiceError(c, err)
		return
	}

	c.Header("Location", "/api/orders/key/"+resp.OrderKey)
	c.JSON(http.StatusCreated, resp)
}

// GetByID handles GET /api/orders/:id (owner or ADMIN).
func (h *OrderHandler) GetByID(c *gin.Context) {
	caller, ok := security.GetClaims(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, dto.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized, c.Request.URL.Path))
		return
	}
	idStr := c.Param("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Invalid order id: "+idStr, c.Request.URL.Path))
		return
	}
	resp, err := h.svc.GetByID(c.Request.Context(), id, caller)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// GetByOrderKey handles GET /api/orders/key/:orderKey (owner or ADMIN).
func (h *OrderHandler) GetByOrderKey(c *gin.Context) {
	caller, ok := security.GetClaims(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, dto.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized, c.Request.URL.Path))
		return
	}
	orderKey := c.Param("orderKey")
	resp, err := h.svc.GetByOrderKey(c.Request.Context(), orderKey, caller)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// ListMine handles GET /api/orders/me (USER, ADMIN).
func (h *OrderHandler) ListMine(c *gin.Context) {
	caller, ok := security.GetClaims(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, dto.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized, c.Request.URL.Path))
		return
	}
	page, _ := strconv.Atoi(c.DefaultQuery("page", "0"))
	size, _ := strconv.Atoi(c.DefaultQuery("size", "20"))
	resp, err := h.svc.ListMine(c.Request.Context(), caller, page, size)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// Confirm handles POST /api/orders/key/:orderKey/confirm (ADMIN only).
func (h *OrderHandler) Confirm(c *gin.Context) {
	ctx := c.Request.Context()
	if rawAuth, exists := c.Get(security.RawAuthHeaderKey); exists {
		if s, ok := rawAuth.(string); ok {
			ctx = client.WithAuthorization(ctx, s)
		}
	}
	orderKey := c.Param("orderKey")
	resp, err := h.svc.Confirm(ctx, orderKey)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// Cancel handles POST /api/orders/key/:orderKey/cancel (USER, ADMIN).
func (h *OrderHandler) Cancel(c *gin.Context) {
	caller, ok := security.GetClaims(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, dto.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized, c.Request.URL.Path))
		return
	}
	ctx := c.Request.Context()
	if rawAuth, exists := c.Get(security.RawAuthHeaderKey); exists {
		if s, ok := rawAuth.(string); ok {
			ctx = client.WithAuthorization(ctx, s)
		}
	}
	reason := strings.TrimSpace(c.Query("reason"))
	if reason == "" {
		reason = "Cancelled by request"
	}
	orderKey := c.Param("orderKey")
	resp, err := h.svc.Cancel(ctx, orderKey, reason, caller)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func writeServiceError(c *gin.Context, err error) {
	var appErr *service.AppError
	if errors.As(err, &appErr) {
		if appErr.RetryAfter != "" {
			c.Header("Retry-After", appErr.RetryAfter)
		}
		if len(appErr.FieldErrs) > 0 {
			c.JSON(appErr.Status, dto.NewValidationErrorResponse(appErr.Message, c.Request.URL.Path, appErr.FieldErrs))
			return
		}
		c.JSON(appErr.Status, dto.NewErrorResponse(appErr.Status, appErr.Label, appErr.Message, c.Request.URL.Path))
		return
	}
	c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(
		http.StatusInternalServerError,
		"Internal Server Error",
		"An unexpected error occurred.",
		c.Request.URL.Path,
	))
}
