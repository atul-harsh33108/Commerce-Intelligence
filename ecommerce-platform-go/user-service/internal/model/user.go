package model

import "time"

const (
	RoleUser  = "USER"
	RoleAdmin = "ADMIN"
)

// User maps directly to public.users defined in migrations/V1__init.sql.
type User struct {
	ID                int64     `gorm:"primaryKey;column:id;autoIncrement"`
	Username          string    `gorm:"column:username;size:100;not null"`
	Email             string    `gorm:"column:email;size:200;not null"`
	Password          string    `gorm:"column:password;size:100;not null"`
	Role              string    `gorm:"column:role;size:20;not null;default:USER"`
	CustomerKey       *string   `gorm:"column:customer_key;size:64"`
	CustomerUniqueKey *string   `gorm:"column:customer_unique_key;size:64"`
	City              *string   `gorm:"column:city;size:100"`
	State             *string   `gorm:"column:state;size:4"`
	ZipPrefix         *string   `gorm:"column:zip_prefix;size:12"`
	Version           int64     `gorm:"column:version;not null;default:0"`
	CreatedAt         time.Time `gorm:"column:created_at;autoCreateTime"`
	UpdatedAt         time.Time `gorm:"column:updated_at;autoUpdateTime"`
}

func (User) TableName() string {
	return "users"
}

// RegisterRequest intentionally omits any role field; registration always creates a USER.
type RegisterRequest struct {
	Username string `json:"username"`
	Email    string `json:"email"`
	Password string `json:"password"`
}

type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type LoginResponse struct {
	Token     string `json:"token"`
	TokenType string `json:"tokenType"`
	ExpiresIn int64  `json:"expiresIn"`
	Username  string `json:"username"`
	Role      string `json:"role"`
}

// UserResponse serializes nullable fields explicitly as JSON null (no omitempty).
type UserResponse struct {
	ID          int64   `json:"id"`
	Username    string  `json:"username"`
	Email       string  `json:"email"`
	Role        string  `json:"role"`
	CustomerKey *string `json:"customerKey"`
	City        *string `json:"city"`
	State       *string `json:"state"`
}

func UserResponseFrom(u *User) UserResponse {
	return UserResponse{
		ID:          u.ID,
		Username:    u.Username,
		Email:       u.Email,
		Role:        u.Role,
		CustomerKey: u.CustomerKey,
		City:        u.City,
		State:       u.State,
	}
}

// ErrorResponse matches docs/go-port-contracts.md Section 1.2.
// Only FieldErrors uses omitempty.
type ErrorResponse struct {
	Timestamp   string            `json:"timestamp"`
	Status      int               `json:"status"`
	Error       string            `json:"error"`
	Message     string            `json:"message"`
	Path        string            `json:"path"`
	FieldErrors map[string]string `json:"fieldErrors,omitempty"`
}

func NewErrorResponse(status int, errText, message, path string) ErrorResponse {
	return ErrorResponse{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Status:    status,
		Error:     errText,
		Message:   message,
		Path:      path,
	}
}

func NewValidationErrorResponse(path string, fieldErrors map[string]string) ErrorResponse {
	return ErrorResponse{
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Status:      400,
		Error:       "Bad Request",
		Message:     "Request validation failed.",
		Path:        path,
		FieldErrors: fieldErrors,
	}
}
