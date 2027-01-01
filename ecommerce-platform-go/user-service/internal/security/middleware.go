package security

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/ecommerce/user-service/internal/model"
)

const (
	contextUserKey = "authenticatedUser"
	bearerPrefix   = "Bearer "

	MsgUnauthorized = "Authentication required. Send a valid Bearer token."
	MsgForbidden    = "You do not have permission to perform this action."
)

// VerifierProvider returns the active JWT verifier (allows atomic config reload).
type VerifierProvider func() *JWTManager

// JWTAuthMiddleware parses `Authorization: Bearer <token>` and attaches the verified
// AuthenticatedUser to the Gin context. It NEVER rejects directly — missing or invalid
// tokens leave the request anonymous. X-Auth-* headers are completely ignored.
func JWTAuthMiddleware(provider VerifierProvider) gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if strings.HasPrefix(authHeader, bearerPrefix) {
			token := strings.TrimSpace(strings.TrimPrefix(authHeader, bearerPrefix))
			if token != "" {
				if mgr := provider(); mgr != nil {
					if caller, err := mgr.Verify(token); err == nil {
						c.Set(contextUserKey, caller)
					}
				}
			}
		}
		c.Next()
	}
}

// CurrentUser extracts the authenticated caller from the Gin context.
func CurrentUser(c *gin.Context) (AuthenticatedUser, bool) {
	val, exists := c.Get(contextUserKey)
	if !exists {
		return AuthenticatedUser{}, false
	}
	u, ok := val.(AuthenticatedUser)
	return u, ok
}

// RequireAuth rejects anonymous requests with the exact 401 ErrorResponse envelope.
func RequireAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		if _, ok := CurrentUser(c); !ok {
			c.AbortWithStatusJSON(http.StatusUnauthorized,
				model.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", MsgUnauthorized, c.Request.URL.Path))
			return
		}
		c.Next()
	}
}

// RequireRoles rejects anonymous requests with 401 and unauthorized roles with 403.
func RequireRoles(allowed ...string) gin.HandlerFunc {
	roleSet := make(map[string]bool, len(allowed))
	for _, r := range allowed {
		roleSet[strings.ToUpper(strings.TrimSpace(r))] = true
	}
	return func(c *gin.Context) {
		user, ok := CurrentUser(c)
		if !ok {
			c.AbortWithStatusJSON(http.StatusUnauthorized,
				model.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", MsgUnauthorized, c.Request.URL.Path))
			return
		}
		if !roleSet[strings.ToUpper(strings.TrimSpace(user.Role))] {
			c.AbortWithStatusJSON(http.StatusForbidden,
				model.NewErrorResponse(http.StatusForbidden, "Forbidden", MsgForbidden, c.Request.URL.Path))
			return
		}
		c.Next()
	}
}
