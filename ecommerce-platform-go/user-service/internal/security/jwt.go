package security

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// AuthenticatedUser holds the verified caller extracted from a Bearer JWT.
type AuthenticatedUser struct {
	Username string
	UserID   int64
	Role     string
}

// SelectSigningMethod matches jjwt 0.13.0 Keys.hmacShaKeyFor byte-length selection:
//   - 32..47 bytes -> HS256
//   - 48..63 bytes -> HS384 (matches 54-byte dev secret and 55-byte test secret)
//   - >= 64 bytes  -> HS512
func SelectSigningMethod(secret []byte) (jwt.SigningMethod, error) {
	n := len(secret)
	switch {
	case n < 32:
		return nil, fmt.Errorf("jwt secret must be at least 32 bytes, got %d", n)
	case n < 48:
		return jwt.SigningMethodHS256, nil
	case n < 64:
		return jwt.SigningMethodHS384, nil
	default:
		return jwt.SigningMethodHS512, nil
	}
}

// JWTManager signs and verifies HMAC JWTs using raw UTF-8 secret bytes (never base64-decoded).
type JWTManager struct {
	key               []byte
	method            jwt.SigningMethod
	issuer            string
	expirationMinutes int
	parser            *jwt.Parser
	nowFn             func() time.Time
}

// NewJWTManager constructs a signer/verifier for the given raw UTF-8 secret, issuer, and TTL.
func NewJWTManager(secret, issuer string, expirationMinutes int) (*JWTManager, error) {
	key := []byte(secret)
	method, err := SelectSigningMethod(key)
	if err != nil {
		return nil, err
	}
	if issuer == "" {
		return nil, errors.New("jwt issuer must not be empty")
	}
	if expirationMinutes <= 0 {
		expirationMinutes = 60
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"HS256", "HS384", "HS512"}),
		jwt.WithIssuer(issuer),
		jwt.WithExpirationRequired(),
		jwt.WithJSONNumber(),
	)
	return &JWTManager{
		key:               key,
		method:            method,
		issuer:            issuer,
		expirationMinutes: expirationMinutes,
		parser:            parser,
		nowFn:             time.Now,
	}, nil
}

// Algorithm returns the selected HMAC algorithm name (HS256, HS384, or HS512).
func (m *JWTManager) Algorithm() string {
	return m.method.Alg()
}

// ExpirationSeconds returns the configured token lifetime in seconds.
func (m *JWTManager) ExpirationSeconds() int64 {
	return int64(m.expirationMinutes) * 60
}

// Generate signs a new JWT with exact contract claims: sub, iss, role, uid, iat, exp.
func (m *JWTManager) Generate(userID int64, username, role string) (string, error) {
	now := m.nowFn().UTC().Truncate(time.Second)
	exp := now.Add(time.Duration(m.expirationMinutes) * time.Minute)
	claims := jwt.MapClaims{
		"sub":  username,
		"iss":  m.issuer,
		"role": role,
		"uid":  userID,
		"iat":  now.Unix(),
		"exp":  exp.Unix(),
	}
	tok := jwt.NewWithClaims(m.method, claims)
	return tok.SignedString(m.key)
}

// Verify parses and validates tokenString. Accepts HS256/HS384/HS512 only; rejects none and
// asymmetric algorithms; enforces issuer and exp.
func (m *JWTManager) Verify(tokenString string) (AuthenticatedUser, error) {
	mapClaims := jwt.MapClaims{}
	tok, err := m.parser.ParseWithClaims(tokenString, mapClaims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return m.key, nil
	})
	if err != nil || !tok.Valid {
		return AuthenticatedUser{}, fmt.Errorf("invalid token: %w", err)
	}

	sub, _ := mapClaims["sub"].(string)
	if sub == "" {
		return AuthenticatedUser{}, errors.New("token missing sub claim")
	}
	role, _ := mapClaims["role"].(string)
	if role == "" && mapClaims["role"] != nil {
		role = fmt.Sprint(mapClaims["role"])
	}

	var uid int64
	if rawUID, ok := mapClaims["uid"]; ok && rawUID != nil {
		switch v := rawUID.(type) {
		case json.Number:
			uid, _ = v.Int64()
		case float64:
			uid = int64(v)
		case int64:
			uid = v
		case string:
			uid, _ = strconv.ParseInt(v, 10, 64)
		}
	}

	return AuthenticatedUser{
		Username: sub,
		UserID:   uid,
		Role:     role,
	}, nil
}
