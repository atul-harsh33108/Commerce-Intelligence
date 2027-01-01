package service

import (
	"fmt"
	"net/http"
)

// AppError maps domain errors directly to exact HTTP status codes and ErrorResponse envelopes.
type AppError struct {
	Status     int
	Label      string
	Message    string
	RetryAfter string
	FieldErrs  map[string]string
}

func (e *AppError) Error() string { return e.Message }

func NotFound(msg string) *AppError {
	return &AppError{Status: http.StatusNotFound, Label: "Not Found", Message: msg}
}

func Forbidden(msg string) *AppError {
	return &AppError{Status: http.StatusForbidden, Label: "Forbidden", Message: msg}
}

func BadRequest(msg string, fields map[string]string) *AppError {
	return &AppError{Status: http.StatusBadRequest, Label: "Bad Request", Message: msg, FieldErrs: fields}
}

func Conflict(msg string, fields map[string]string) *AppError {
	return &AppError{Status: http.StatusConflict, Label: "Conflict", Message: msg, FieldErrs: fields}
}

func ServiceUnavailable(msg, retryAfter string) *AppError {
	return &AppError{Status: http.StatusServiceUnavailable, Label: "Service Unavailable", Message: msg, RetryAfter: retryAfter}
}

func formatBracketList(items []string) string {
	if len(items) == 0 {
		return "[]"
	}
	s := "["
	for i, it := range items {
		if i > 0 {
			s += ", "
		}
		s += it
	}
	return s + "]"
}

func errUnknownProducts(keys []string) *AppError {
	return NotFound(fmt.Sprintf("Unknown product key(s): %s", formatBracketList(keys)))
}

func errNotForSale(keys []string) *AppError {
	return NotFound(fmt.Sprintf("Product(s) not currently for sale: %s", formatBracketList(keys)))
}
