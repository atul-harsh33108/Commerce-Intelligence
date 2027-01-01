package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"

	"github.com/ecommerce/user-service/internal/model"
	"github.com/ecommerce/user-service/internal/repo"
	"github.com/ecommerce/user-service/internal/security"
)

const (
	// Exact hash from scripts/create_admin.py for "admin-dev-password".
	createAdminHash = "$2a$10$ZjlM6OdSbMi3S8fvKWCUjubT3EJdpNXdV5f/Lrl2iOxpOEl1SrP6e"
	devSecret54     = "dev-only-signing-key-not-used-anywhere-else-0123456789"
)

type memoryRepo struct {
	nextID int64
	byUser map[string]*model.User
	byID   map[int64]*model.User
	byMail map[string]*model.User
}

func newMemoryRepo() *memoryRepo {
	return &memoryRepo{
		nextID: 1,
		byUser: make(map[string]*model.User),
		byID:   make(map[int64]*model.User),
		byMail: make(map[string]*model.User),
	}
}

func (m *memoryRepo) ExistsByUsername(_ context.Context, username string) (bool, error) {
	_, ok := m.byUser[username]
	return ok, nil
}

func (m *memoryRepo) ExistsByEmail(_ context.Context, email string) (bool, error) {
	_, ok := m.byMail[email]
	return ok, nil
}

func (m *memoryRepo) FindByUsername(_ context.Context, username string) (*model.User, error) {
	u, ok := m.byUser[username]
	if !ok {
		return nil, repo.ErrNotFound
	}
	return u, nil
}

func (m *memoryRepo) FindByID(_ context.Context, id int64) (*model.User, error) {
	u, ok := m.byID[id]
	if !ok {
		return nil, repo.ErrNotFound
	}
	return u, nil
}

func (m *memoryRepo) Create(_ context.Context, u *model.User) error {
	u.ID = m.nextID
	m.nextID++
	cp := *u
	m.byUser[cp.Username] = &cp
	m.byID[cp.ID] = &cp
	m.byMail[cp.Email] = &cp
	return nil
}

func TestBcryptVerifiesCreateAdminPyHash(t *testing.T) {
	if err := bcrypt.CompareHashAndPassword([]byte(createAdminHash), []byte("admin-dev-password")); err != nil {
		t.Fatalf("failed to verify scripts/create_admin.py hash: %v", err)
	}
	if err := bcrypt.CompareHashAndPassword([]byte(createAdminHash), []byte("wrong-password")); err == nil {
		t.Fatal("expected wrong password to fail verification")
	}
}

func TestRegisterLoginAndNullSerialization(t *testing.T) {
	r := newMemoryRepo()
	jwtMgr, err := security.NewJWTManager(devSecret54, "ecommerce", 60)
	if err != nil {
		t.Fatalf("NewJWTManager: %v", err)
	}
	svc := NewUserService(r, func() *security.JWTManager { return jwtMgr }, nil)

	ctx := context.Background()
	reg, err := svc.Register(ctx, model.RegisterRequest{
		Username: "alice",
		Email:    "alice@example.com",
		Password: "secret-password-1",
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if reg.Role != model.RoleUser {
		t.Errorf("Role = %q, want USER", reg.Role)
	}

	raw, err := json.Marshal(reg)
	if err != nil {
		t.Fatalf("marshal UserResponse: %v", err)
	}
	for _, want := range []string{`"customerKey":null`, `"city":null`, `"state":null`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("UserResponse JSON %s missing explicit null %s", string(raw), want)
		}
	}

	// Duplicate username / email messages
	_, err = svc.Register(ctx, model.RegisterRequest{
		Username: "alice",
		Email:    "alice2@example.com",
		Password: "secret-password-1",
	})
	var dupErr *DuplicateError
	if !errors.As(err, &dupErr) || dupErr.Message != "Username 'alice' is taken." {
		t.Errorf("unexpected duplicate username error: %v", err)
	}

	_, err = svc.Register(ctx, model.RegisterRequest{
		Username: "alice2",
		Email:    "alice@example.com",
		Password: "secret-password-1",
	})
	if !errors.As(err, &dupErr) || dupErr.Message != "That email address is already registered." {
		t.Errorf("unexpected duplicate email error: %v", err)
	}

	// Successful login
	loginResp, err := svc.Login(ctx, model.LoginRequest{Username: "alice", Password: "secret-password-1"})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if loginResp.TokenType != "Bearer" || loginResp.ExpiresIn != 3600 || loginResp.Role != "USER" {
		t.Errorf("unexpected loginResp: %+v", loginResp)
	}

	// Wrong password and unknown user return identical error
	if _, err := svc.Login(ctx, model.LoginRequest{Username: "alice", Password: "wrong"}); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("wrong password err = %v, want ErrInvalidCredentials", err)
	}
	if _, err := svc.Login(ctx, model.LoginRequest{Username: "nobody", Password: "wrong"}); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("unknown user err = %v, want ErrInvalidCredentials", err)
	}

	// Verify create_admin.py seeded user can log in via UserService
	adminPass := createAdminHash
	r.byUser["admin-seed"] = &model.User{
		ID:       999,
		Username: "admin-seed",
		Email:    "admin-seed@example.com",
		Password: adminPass,
		Role:     model.RoleAdmin,
	}
	adminLogin, err := svc.Login(ctx, model.LoginRequest{Username: "admin-seed", Password: "admin-dev-password"})
	if err != nil {
		t.Fatalf("seeded admin login failed: %v", err)
	}
	if adminLogin.Role != model.RoleAdmin {
		t.Errorf("admin role = %q, want ADMIN", adminLogin.Role)
	}
}
