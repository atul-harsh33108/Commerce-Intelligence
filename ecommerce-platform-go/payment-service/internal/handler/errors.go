package handler

import (
	"errors"
	"net/http"

	"github.com/ecommerce/payment-service/internal/dto"
	"github.com/ecommerce/payment-service/internal/service"
	"github.com/gin-gonic/gin"
)

func handleServiceError(c *gin.Context, err error) {
	path := c.Request.URL.Path
	switch {
	case errors.Is(err, service.ErrNoPayments), errors.Is(err, service.ErrNoCapturedPayment):
		c.JSON(http.StatusNotFound, dto.NewErrorResponse(http.StatusNotFound, "Not Found", err.Error(), path))
	case errors.Is(err, service.ErrInvalidArgument):
		c.JSON(http.StatusBadRequest, dto.NewErrorResponse(http.StatusBadRequest, "Bad Request", err.Error(), path))
	default:
		c.JSON(http.StatusInternalServerError, dto.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "An unexpected error occurred.", path))
	}
}
