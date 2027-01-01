package handler

import (
	"errors"
	"log/slog"
	"net/http"
	"net/mail"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"github.com/ecommerce/user-service/internal/actuator"
	"github.com/ecommerce/user-service/internal/model"
	"github.com/ecommerce/user-service/internal/security"
	"github.com/ecommerce/user-service/internal/service"
	"github.com/ecommerce/user-service/internal/telemetry"
)

// Dependencies wires all HTTP handler collaborators.
type Dependencies struct {
	UserService *service.UserService
	JWTProvider security.VerifierProvider
	Actuator    *actuator.Handler
	Telemetry   *telemetry.Telemetry
	Logger      *slog.Logger
}

// NewRouter constructs the Gin engine with exact route permissions, error envelopes,
// telemetry middleware, and no-stacktrace panic recovery.
func NewRouter(deps Dependencies) *gin.Engine {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}

	r := gin.New()
	r.Use(jsonRecovery(logger))
	if deps.Telemetry != nil {
		r.Use(deps.Telemetry.GinMiddleware())
	}
	r.Use(security.JWTAuthMiddleware(deps.JWTProvider))

	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound,
			model.NewErrorResponse(http.StatusNotFound, "Not Found", "Resource not found.", c.Request.URL.Path))
	})

	h := &userHandler{
		svc:    deps.UserService,
		logger: logger,
	}

	// Public auth endpoints
	auth := r.Group("/api/auth")
	{
		auth.POST("/register", h.register)
		auth.POST("/login", h.login)
	}

	// Protected user endpoints — /me MUST be registered before /:id
	users := r.Group("/api/users")
	{
		users.GET("/me", security.RequireRoles(model.RoleUser, model.RoleAdmin), h.me)
		users.GET("/:id", security.RequireRoles(model.RoleAdmin), h.byID)
	}

	// Actuator endpoints
	if deps.Actuator != nil {
		act := r.Group("/actuator")
		{
			act.GET("/health", deps.Actuator.Health)
			act.GET("/health/liveness", deps.Actuator.Liveness)
			act.GET("/health/readiness", deps.Actuator.Readiness)
			act.GET("/prometheus", deps.Actuator.Prometheus())

			adminAct := act.Group("")
			adminAct.Use(security.RequireRoles(model.RoleAdmin))
			{
				adminAct.GET("/info", deps.Actuator.Info)
				adminAct.GET("/env", deps.Actuator.Env)
				adminAct.POST("/refresh", deps.Actuator.Refresh)
			}
		}
	}

	return r
}

type userHandler struct {
	svc    *service.UserService
	logger *slog.Logger
}

func (h *userHandler) register(c *gin.Context) {
	var req model.RegisterRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest,
			model.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Malformed JSON request body.", c.Request.URL.Path))
		return
	}

	if fieldErrors := validateRegister(req); len(fieldErrors) > 0 {
		c.JSON(http.StatusBadRequest, model.NewValidationErrorResponse(c.Request.URL.Path, fieldErrors))
		return
	}

	resp, err := h.svc.Register(c.Request.Context(), req)
	if err != nil {
		var dupErr *service.DuplicateError
		if errors.As(err, &dupErr) {
			c.JSON(http.StatusConflict,
				model.NewErrorResponse(http.StatusConflict, "Conflict", dupErr.Message, c.Request.URL.Path))
			return
		}
		h.logger.Error("register failed", "err", err)
		c.JSON(http.StatusInternalServerError,
			model.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Internal server error.", c.Request.URL.Path))
		return
	}

	c.JSON(http.StatusCreated, resp)
}

func (h *userHandler) login(c *gin.Context) {
	var req model.LoginRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest,
			model.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Malformed JSON request body.", c.Request.URL.Path))
		return
	}

	if fieldErrors := validateLogin(req); len(fieldErrors) > 0 {
		c.JSON(http.StatusBadRequest, model.NewValidationErrorResponse(c.Request.URL.Path, fieldErrors))
		return
	}

	resp, err := h.svc.Login(c.Request.Context(), req)
	if err != nil {
		if errors.Is(err, service.ErrInvalidCredentials) {
			c.JSON(http.StatusUnauthorized,
				model.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", service.ErrInvalidCredentials.Error(), c.Request.URL.Path))
			return
		}
		h.logger.Error("login failed", "err", err)
		c.JSON(http.StatusInternalServerError,
			model.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Internal server error.", c.Request.URL.Path))
		return
	}

	c.JSON(http.StatusOK, resp)
}

func (h *userHandler) me(c *gin.Context) {
	caller, ok := security.CurrentUser(c)
	if !ok {
		c.JSON(http.StatusUnauthorized,
			model.NewErrorResponse(http.StatusUnauthorized, "Unauthorized", security.MsgUnauthorized, c.Request.URL.Path))
		return
	}

	resp, err := h.svc.ByUsername(c.Request.Context(), caller.Username)
	if err != nil {
		var nfErr *service.NotFoundError
		if errors.As(err, &nfErr) {
			c.JSON(http.StatusNotFound,
				model.NewErrorResponse(http.StatusNotFound, "Not Found", nfErr.Message, c.Request.URL.Path))
			return
		}
		h.logger.Error("get me failed", "username", caller.Username, "err", err)
		c.JSON(http.StatusInternalServerError,
			model.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Internal server error.", c.Request.URL.Path))
		return
	}

	c.JSON(http.StatusOK, resp)
}

func (h *userHandler) byID(c *gin.Context) {
	rawID := c.Param("id")
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		c.JSON(http.StatusBadRequest,
			model.NewErrorResponse(http.StatusBadRequest, "Bad Request", "Invalid user id.", c.Request.URL.Path))
		return
	}

	resp, err := h.svc.ByID(c.Request.Context(), id)
	if err != nil {
		var nfErr *service.NotFoundError
		if errors.As(err, &nfErr) {
			c.JSON(http.StatusNotFound,
				model.NewErrorResponse(http.StatusNotFound, "Not Found", nfErr.Message, c.Request.URL.Path))
			return
		}
		h.logger.Error("get user by id failed", "id", id, "err", err)
		c.JSON(http.StatusInternalServerError,
			model.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Internal server error.", c.Request.URL.Path))
		return
	}

	c.JSON(http.StatusOK, resp)
}

func validateRegister(req model.RegisterRequest) map[string]string {
	errs := make(map[string]string)

	if strings.TrimSpace(req.Username) == "" {
		errs["username"] = "must not be blank"
	} else if n := utf8.RuneCountInString(req.Username); n < 3 || n > 100 {
		errs["username"] = "size must be between 3 and 100"
	}

	if strings.TrimSpace(req.Email) == "" {
		errs["email"] = "must not be blank"
	} else if utf8.RuneCountInString(req.Email) > 200 {
		errs["email"] = "size must be between 0 and 200"
	} else if !isValidEmail(req.Email) {
		errs["email"] = "must be a well-formed email address"
	}

	if strings.TrimSpace(req.Password) == "" {
		errs["password"] = "must not be blank"
	} else if n := len(req.Password); n < 8 || n > 72 {
		errs["password"] = "password must be 8-72 characters"
	}

	return errs
}

func validateLogin(req model.LoginRequest) map[string]string {
	errs := make(map[string]string)
	if strings.TrimSpace(req.Username) == "" {
		errs["username"] = "must not be blank"
	}
	if strings.TrimSpace(req.Password) == "" {
		errs["password"] = "must not be blank"
	}
	return errs
}

func isValidEmail(s string) bool {
	if strings.ContainsAny(s, " \t\r\n") {
		return false
	}
	addr, err := mail.ParseAddress(s)
	if err != nil || addr.Address != s {
		return false
	}
	local, domain, ok := strings.Cut(addr.Address, "@")
	return ok && local != "" && domain != "" && !strings.Contains(domain, "@")
}

func jsonRecovery(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Error("unhandled panic", "path", c.Request.URL.Path, "panic", rec)
				c.AbortWithStatusJSON(http.StatusInternalServerError,
					model.NewErrorResponse(http.StatusInternalServerError, "Internal Server Error", "Internal server error.", c.Request.URL.Path))
			}
		}()
		c.Next()
	}
}
