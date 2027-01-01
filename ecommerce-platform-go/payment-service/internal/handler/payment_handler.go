package handler

import (
	"net/http"
	"strings"

	"github.com/ecommerce/payment-service/internal/dto"
	"github.com/ecommerce/payment-service/internal/model"
	"github.com/ecommerce/payment-service/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
)

// PaymentHandler implements /api/payments endpoints.
type PaymentHandler struct {
	svc *service.PaymentService
}

func NewPaymentHandler(svc *service.PaymentService) *PaymentHandler {
	return &PaymentHandler{svc: svc}
}

// Pay handles POST /api/payments (USER, ADMIN).
func (h *PaymentHandler) Pay(c *gin.Context) {
	var req dto.PaymentRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Invalid JSON request body.", c.Request.URL.Path))
		return
	}

	fieldErrors := validatePaymentRequest(req)
	if len(fieldErrors) > 0 {
		c.JSON(http.StatusBadRequest, dto.NewValidationErrorResponse("Request validation failed.", c.Request.URL.Path, fieldErrors))
		return
	}

	payment, err := h.svc.Pay(c.Request.Context(), service.PayInput{
		OrderKey:     strings.TrimSpace(req.OrderKey),
		Sequential:   *req.Sequential,
		Method:       strings.ToUpper(strings.TrimSpace(req.Method)),
		Installments: *req.Installments,
		Amount:       *req.Amount,
	})
	if err != nil {
		handleServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, dto.FromModel(payment))
}

// GetByOrder handles GET /api/payments/order/:orderKey (USER, ADMIN).
func (h *PaymentHandler) GetByOrder(c *gin.Context) {
	orderKey := c.Param("orderKey")
	payments, err := h.svc.GetByOrderKey(c.Request.Context(), orderKey)
	if err != nil {
		handleServiceError(c, err)
		return
	}
	out := make([]dto.PaymentResponse, 0, len(payments))
	for _, p := range payments {
		out = append(out, dto.FromModel(p))
	}
	c.JSON(http.StatusOK, out)
}

// Refund handles POST /api/payments/order/:orderKey/refund (ADMIN only).
func (h *PaymentHandler) Refund(c *gin.Context) {
	orderKey := c.Param("orderKey")
	reason := c.DefaultQuery("reason", service.DefaultRefundReason)
	if strings.TrimSpace(reason) == "" {
		reason = service.DefaultRefundReason
	}

	refund, err := h.svc.Refund(c.Request.Context(), orderKey, reason)
	if err != nil {
		handleServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, dto.FromModel(refund))
}

func validatePaymentRequest(req dto.PaymentRequest) map[string]string {
	errs := map[string]string{}
	if strings.TrimSpace(req.OrderKey) == "" {
		errs["orderKey"] = "orderKey must not be blank"
	} else if len(strings.TrimSpace(req.OrderKey)) > 64 {
		errs["orderKey"] = "orderKey must be at most 64 characters"
	}
	if req.Sequential == nil || *req.Sequential < 1 {
		errs["sequential"] = "sequential must be >= 1"
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		errs["method"] = "method must not be blank"
	} else if !model.ValidMethods[method] {
		errs["method"] = "method must be one of CREDIT_CARD, BOLETO, VOUCHER, DEBIT_CARD, NOT_DEFINED"
	}
	if req.Installments == nil || *req.Installments < 1 {
		errs["installments"] = "installments must be >= 1"
	}
	if req.Amount == nil || req.Amount.LessThanOrEqual(decimal.Zero) {
		errs["amount"] = "amount must be greater than 0"
	}
	return errs
}
