package security

import (
	"net/http"
	"strings"

	"github.com/ecommerce/order-service/internal/dto"
	"github.com/gin-gonic/gin"
)

const (
	ClaimsContextKey = "auth_claims"
	RawAuthHeaderKey = "auth_raw_header"

	MsgUnauthorized = "Authentication required. Send a valid Bearer token."
	MsgForbidden    = "You do not have permission to perform this action."
)

// AuthParser parses Authorization: Bearer <token> and attaches verified Claims to context
// WITHOUT rejecting anonymous or invalid requests. Route-level guards decide 401/403.
// Forged X-Auth-* headers are strictly ignored (docs/go-port-contracts.md Section 1.1).
func AuthParser(verifierFn func() *JWTVerifier) gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.GetHeader("Authorization")
		if strings.HasPrefix(header, "Bearer ") {
			token := strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
			if token != "" && verifierFn != nil {
				if v := verifierFn(); v != nil {
					if claims, err := v.Verify(token); err == nil {
						c.Set(ClaimsContextKey, claims)
						c.Set(RawAuthHeaderKey, header)
					}
				}
			}
		}
		c.Next()
	}
}

// GetClaims returns the authenticated caller's Claims, if present.
func GetClaims(c *gin.Context) (Claims, bool) {
	val, ok := c.Get(ClaimsContextKey)
	if !ok {
		return Claims{}, false
	}
	claims, ok := val.(Claims)
	return claims, ok
}

// RequireRole rejects unauthenticated requests with 401 and unauthorized roles with 403,
// using the exact platform ErrorResponse envelope and messages.
func RequireRole(roles ...string) gin.HandlerFunc {
	allowed := make(map[string]bool, len(roles))
	for _, r := range roles {
		allowed[strings.ToUpper(r)] = true
	}
	return func(c *gin.Context) {
		claims, ok := GetClaims(c)
		if !ok {
			c.AbortWithStatusJSON(
				http.StatusUnauthorized,
				dto.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", MsgUnauthorized, c.Request.URL.Path),
			)
			return
		}
		if !allowed[strings.ToUpper(claims.Role)] {
			c.AbortWithStatusJSON(
				http.StatusForbidden,
				dto.NewErrorResponse(http.StatusForbidden, "Forbidden", MsgForbidden, c.Request.URL.Path),
			)
			return
		}
		c.Next()
	}
}
