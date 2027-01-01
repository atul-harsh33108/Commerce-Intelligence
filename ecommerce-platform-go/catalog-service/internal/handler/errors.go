package handler

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/ecommerce/catalog-service/internal/repository"
	"github.com/gin-gonic/gin"
)

func writeError(c *gin.Context, status int, errText, message string) {
	c.JSON(status, dto.NewErrorResponse(status, errText, message, c.Request.URL.Path))
}

func handleServiceError(c *gin.Context, err error, notFoundMsg string, logger *slog.Logger) {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		writeError(c, http.StatusNotFound, "Not Found", notFoundMsg)
	case errors.Is(err, repository.ErrDuplicateKey):
		logger.Warn("constraint violation", "path", c.Request.URL.Path, "err", err)
		writeError(c, http.StatusConflict, "Conflict", "That product key already exists.")
	case errors.Is(err, repository.ErrOptimistic):
		writeError(c, http.StatusConflict, "Conflict", "This product was modified by someone else. Re-read it and retry.")
	default:
		logger.Error("unhandled error", "path", c.Request.URL.Path, "err", err)
		writeError(c, http.StatusInternalServerError, "Internal Server Error", fmt.Sprintf("An unexpected error occurred."))
	}
}
