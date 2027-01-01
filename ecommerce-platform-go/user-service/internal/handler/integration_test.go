package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/ecommerce/user-service/internal/actuator"
	"github.com/ecommerce/user-service/internal/config"
	"github.com/ecommerce/user-service/internal/handler"
	"github.com/ecommerce/user-service/internal/migrate"
	"github.com/ecommerce/user-service/internal/model"
	"github.com/ecommerce/user-service/internal/repo"
	"github.com/ecommerce/user-service/internal/security"
	"github.com/ecommerce/user-service/internal/service"
	"github.com/ecommerce/user-service/internal/telemetry"
)

const integrationSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789"

func connectTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	rawURL := os.Getenv("TEST_DB_URL")
	if rawURL == "" {
		rawURL = "jdbc:postgresql://localhost:5433/userdb"
	}
	dsn, err := config.NormalizeDSN(rawURL, "userdb", "userdb", 3*time.Second)
	if err != nil {
		t.Fatalf("NormalizeDSN: %v", err)
	}

	deadline := time.Now().Add(30 * time.Second)
	var db *gorm.DB
	for {
		db, err = gorm.Open(postgres.Open(dsn), &gorm.Config{
			Logger: gormlogger.Default.LogMode(gormlogger.Silent),
		})
		if err == nil {
			sqlDB, dErr := db.DB()
			if dErr == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				pErr := sqlDB.PingContext(ctx)
				cancel()
				if pErr == nil {
					break
				}
				_ = sqlDB.Close()
				err = pErr
			} else {
				err = dErr
			}
		}
		if time.Now().After(deadline) {
			t.Skipf("live Postgres unreachable at %s after 30s; skipping integration test: %v", rawURL, err)
		}
		time.Sleep(1 * time.Second)
	}
	return db
}

func TestUserServiceIntegration(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := connectTestDB(t)
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db.DB(): %v", err)
	}
	defer sqlDB.Close()

	if err := migrate.Run(context.Background(), sqlDB, nil); err != nil {
		t.Fatalf("migrate.Run: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.JWT.Secret = integrationSecret
	cfgMgr, err := config.NewManager(cfg, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	jwtMgr, err := security.NewJWTManager(cfg.JWT.Secret, cfg.JWT.Issuer, cfg.JWT.ExpirationMinutes)
	if err != nil {
		t.Fatalf("NewJWTManager: %v", err)
	}

	tel := telemetry.New("user-service", "", sqlDB, nil)
	defer func() { _ = tel.Shutdown(context.Background()) }()

	userRepo := repo.NewGormUserRepository(db)
	userSvc := service.NewUserService(userRepo, func() *security.JWTManager { return jwtMgr }, nil)
	act := actuator.NewHandler(cfgMgr, tel.Registry, sqlDB, nil)
	router := handler.NewRouter(handler.Dependencies{
		UserService: userSvc,
		JWTProvider: func() *security.JWTManager { return jwtMgr },
		Actuator:    act,
		Telemetry:   tel,
	})

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	userName := "it_user_" + suffix
	userEmail := "it_user_" + suffix + "@example.com"
	adminName := "it_admin_" + suffix
	adminEmail := "it_admin_" + suffix + "@example.com"

	t.Cleanup(func() {
		db.Exec("DELETE FROM users WHERE username IN (?, ?, ?)", userName, adminName, "it_dup_"+suffix)
	})

	// 1. Register 201 + explicit null fields
	regBody := fmt.Sprintf(`{"username":%q,"email":%q,"password":"valid-password-1","role":"ADMIN"}`, userName, userEmail)
	rec := doJSON(router, http.MethodPost, "/api/auth/register", regBody, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var created model.UserResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created user: %v", err)
	}
	if created.Role != model.RoleUser {
		t.Errorf("register must force role=USER, got %q", created.Role)
	}
	if !strings.Contains(rec.Body.String(), `"customerKey":null`) {
		t.Errorf("expected explicit customerKey:null in %s", rec.Body.String())
	}

	// 2. Duplicate username -> 409
	rec = doJSON(router, http.MethodPost, "/api/auth/register",
		fmt.Sprintf(`{"username":%q,"email":%q,"password":"valid-password-1"}`, userName, "it_other_"+suffix+"@example.com"), nil)
	if rec.Code != http.StatusConflict {
		t.Errorf("dup username status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 3. Duplicate email -> 409
	rec = doJSON(router, http.MethodPost, "/api/auth/register",
		fmt.Sprintf(`{"username":%q,"email":%q,"password":"valid-password-1"}`, "it_dup_"+suffix, userEmail), nil)
	if rec.Code != http.StatusConflict {
		t.Errorf("dup email status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 4. Validation 400 with fieldErrors
	rec = doJSON(router, http.MethodPost, "/api/auth/register",
		`{"username":"ab","email":"not-an-email","password":"short"}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("validation status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var errResp model.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode validation error: %v", err)
	}
	if errResp.Message != "Request validation failed." {
		t.Errorf("validation message = %q", errResp.Message)
	}
	if errResp.FieldErrors["password"] != "password must be 8-72 characters" {
		t.Errorf("password fieldError = %q", errResp.FieldErrors["password"])
	}
	if _, ok := errResp.FieldErrors["username"]; !ok {
		t.Errorf("missing username fieldError: %+v", errResp.FieldErrors)
	}
	if _, ok := errResp.FieldErrors["email"]; !ok {
		t.Errorf("missing email fieldError: %+v", errResp.FieldErrors)
	}

	// 5. Login 200
	rec = doJSON(router, http.MethodPost, "/api/auth/login",
		fmt.Sprintf(`{"username":%q,"password":"valid-password-1"}`, userName), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("login status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var loginResp model.LoginResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &loginResp); err != nil {
		t.Fatalf("decode loginResp: %v", err)
	}
	if loginResp.TokenType != "Bearer" || loginResp.ExpiresIn != 3600 || loginResp.Role != "USER" {
		t.Errorf("unexpected loginResp: %+v", loginResp)
	}

	// 6. Wrong password -> 401
	rec = doJSON(router, http.MethodPost, "/api/auth/login",
		fmt.Sprintf(`{"username":%q,"password":"wrong-password"}`, userName), nil)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong password status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 7. Unknown user -> 401
	rec = doJSON(router, http.MethodPost, "/api/auth/login",
		`{"username":"no_such_user_xyz","password":"wrong-password"}`, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("unknown user status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 8. /api/users/me without token -> 401
	rec = doJSON(router, http.MethodGet, "/api/users/me", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("/me unauth status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 9. /api/users/me with valid USER token -> 200
	rec = doJSON(router, http.MethodGet, "/api/users/me", "", map[string]string{
		"Authorization": "Bearer " + loginResp.Token,
	})
	if rec.Code != http.StatusOK {
		t.Errorf("/me auth status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 10. Forged X-Auth-Role: ADMIN without token -> 401
	rec = doJSON(router, http.MethodGet, fmt.Sprintf("/api/users/%d", created.ID), "", map[string]string{
		"X-Auth-User": "admin",
		"X-Auth-Role": "ADMIN",
	})
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("forged X-Auth-Role status = %d, want 401, body = %s", rec.Code, rec.Body.String())
	}

	// 11. /api/users/:id with USER token -> 403
	rec = doJSON(router, http.MethodGet, fmt.Sprintf("/api/users/%d", created.ID), "", map[string]string{
		"Authorization": "Bearer " + loginResp.Token,
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("USER hitting /:id status = %d, want 403, body = %s", rec.Code, rec.Body.String())
	}

	// 12. Seed ADMIN directly in DB, log in, hit /api/users/:id -> 200
	adminHash, err := bcrypt.GenerateFromPassword([]byte("admin-pass-123"), service.BcryptCost)
	if err != nil {
		t.Fatalf("bcrypt admin pass: %v", err)
	}
	adminUser := &model.User{
		Username: adminName,
		Email:    adminEmail,
		Password: string(adminHash),
		Role:     model.RoleAdmin,
	}
	if err := userRepo.Create(context.Background(), adminUser); err != nil {
		t.Fatalf("create admin: %v", err)
	}
	rec = doJSON(router, http.MethodPost, "/api/auth/login",
		fmt.Sprintf(`{"username":%q,"password":"admin-pass-123"}`, adminName), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin login status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var adminLogin model.LoginResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &adminLogin)

	rec = doJSON(router, http.MethodGet, fmt.Sprintf("/api/users/%d", created.ID), "", map[string]string{
		"Authorization": "Bearer " + adminLogin.Token,
	})
	if rec.Code != http.StatusOK {
		t.Errorf("ADMIN hitting /:id status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// 13. Actuator health & prometheus (public) and env (ADMIN)
	for _, ep := range []string{"/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness"} {
		rec = doJSON(router, http.MethodGet, ep, "", nil)
		if rec.Code != http.StatusOK {
			t.Errorf("%s status = %d, body = %s", ep, rec.Code, rec.Body.String())
		}
	}
	rec = doJSON(router, http.MethodGet, "/actuator/prometheus", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/actuator/prometheus status = %d", rec.Code)
	}
	prom := rec.Body.String()
	if !strings.Contains(prom, "http_server_requests_seconds") {
		t.Errorf("prometheus output missing http_server_requests_seconds")
	}
	if !strings.Contains(prom, "db_pool_connections_in_use") {
		t.Errorf("prometheus output missing db_pool_connections_in_use")
	}

	rec = doJSON(router, http.MethodGet, "/actuator/env", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("/actuator/env unauth status = %d, want 401", rec.Code)
	}
	rec = doJSON(router, http.MethodGet, "/actuator/env", "", map[string]string{
		"Authorization": "Bearer " + adminLogin.Token,
	})
	if rec.Code != http.StatusOK {
		t.Errorf("/actuator/env admin status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), integrationSecret) {
		t.Errorf("/actuator/env leaked jwt secret!")
	}
}

func doJSON(r http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	var reader *bytes.Reader
	if body != "" {
		reader = bytes.NewReader([]byte(body))
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}
