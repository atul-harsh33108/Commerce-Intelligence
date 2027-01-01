package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/crypto/bcrypt"

	"github.com/ecommerce/user-service/internal/model"
	"github.com/ecommerce/user-service/internal/repo"
	"github.com/ecommerce/user-service/internal/security"
)

const (
	// BcryptCost matches Java PasswordEncoderConfig / scripts/create_admin.py.
	BcryptCost = 10
	// dummyHash is compared against when login cannot find the requested username so unknown
	// usernames and wrong passwords burn comparable bcrypt CPU time (~100 ms).
	dummyHash = "$2a$10$7EqJtq98hPqEX7fNZaFWoOa1H2vB5S2gzE8Vh0e6xN2n1Q3mLpQ3K"
)

// Domain errors mapped by the HTTP handler to exact ErrorResponse payloads.
type DuplicateError struct {
	Message string
}

func (e *DuplicateError) Error() string { return e.Message }

type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

var ErrInvalidCredentials = errors.New("Invalid username or password.")

// JWTProvider supplies the active JWTManager (supports atomic config reload).
type JWTProvider func() *security.JWTManager

// UserService implements auth and user query business logic.
type UserService struct {
	repo        repo.UserRepository
	jwtProvider JWTProvider
	logger      *slog.Logger
}

func NewUserService(r repo.UserRepository, jwtProvider JWTProvider, logger *slog.Logger) *UserService {
	if logger == nil {
		logger = slog.Default()
	}
	return &UserService{
		repo:        r,
		jwtProvider: jwtProvider,
		logger:      logger,
	}
}

func (s *UserService) Register(ctx context.Context, req model.RegisterRequest) (model.UserResponse, error) {
	exists, err := s.repo.ExistsByUsername(ctx, req.Username)
	if err != nil {
		return model.UserResponse{}, err
	}
	if exists {
		return model.UserResponse{}, &DuplicateError{
			Message: fmt.Sprintf("Username '%s' is taken.", req.Username),
		}
	}

	exists, err = s.repo.ExistsByEmail(ctx, req.Email)
	if err != nil {
		return model.UserResponse{}, err
	}
	if exists {
		return model.UserResponse{}, &DuplicateError{
			Message: "That email address is already registered.",
		}
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), BcryptCost)
	if err != nil {
		return model.UserResponse{}, fmt.Errorf("hash password: %w", err)
	}

	user := &model.User{
		Username: req.Username,
		Email:    req.Email,
		Password: string(hash),
		Role:     model.RoleUser, // Always USER; never accept role from request body.
	}
	if err := s.repo.Create(ctx, user); err != nil {
		if isUniqueViolation(err) {
			s.logger.Warn("unique constraint violation on register", "username", req.Username, "err", err)
			return model.UserResponse{}, &DuplicateError{
				Message: "That username or email is already taken.",
			}
		}
		return model.UserResponse{}, err
	}

	s.logger.Info("registered user", "userId", user.ID, "username", user.Username)
	return model.UserResponseFrom(user), nil
}

func (s *UserService) Login(ctx context.Context, req model.LoginRequest) (model.LoginResponse, error) {
	user, err := s.repo.FindByUsername(ctx, req.Username)
	if errors.Is(err, repo.ErrNotFound) {
		// Burn comparable bcrypt time to prevent username-enumeration timing side channels.
		_ = bcrypt.CompareHashAndPassword([]byte(dummyHash), []byte(req.Password))
		return model.LoginResponse{}, ErrInvalidCredentials
	}
	if err != nil {
		return model.LoginResponse{}, err
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(req.Password)); err != nil {
		return model.LoginResponse{}, ErrInvalidCredentials
	}

	jwtMgr := s.jwtProvider()
	if jwtMgr == nil {
		return model.LoginResponse{}, errors.New("jwt manager is not configured")
	}
	token, err := jwtMgr.Generate(user.ID, user.Username, user.Role)
	if err != nil {
		return model.LoginResponse{}, fmt.Errorf("sign jwt: %w", err)
	}

	s.logger.Info("issued token", "username", user.Username, "role", user.Role, "alg", jwtMgr.Algorithm())
	return model.LoginResponse{
		Token:     token,
		TokenType: "Bearer",
		ExpiresIn: jwtMgr.ExpirationSeconds(),
		Username:  user.Username,
		Role:      user.Role,
	}, nil
}

func (s *UserService) ByUsername(ctx context.Context, username string) (model.UserResponse, error) {
	user, err := s.repo.FindByUsername(ctx, username)
	if errors.Is(err, repo.ErrNotFound) {
		return model.UserResponse{}, &NotFoundError{Message: "No user named " + username}
	}
	if err != nil {
		return model.UserResponse{}, err
	}
	return model.UserResponseFrom(user), nil
}

func (s *UserService) ByID(ctx context.Context, id int64) (model.UserResponse, error) {
	user, err := s.repo.FindByID(ctx, id)
	if errors.Is(err, repo.ErrNotFound) {
		return model.UserResponse{}, &NotFoundError{Message: fmt.Sprintf("No user with id %d", id)}
	}
	if err != nil {
		return model.UserResponse{}, err
	}
	return model.UserResponseFrom(user), nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
