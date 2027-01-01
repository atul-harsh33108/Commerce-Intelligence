package security

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/golang-jwt/jwt/v5"
)

// Claims contains the verified JWT caller identity.
type Claims struct {
	Subject   string
	Role      string
	UserID    int64
	HasUserID bool
}

// JWTVerifier verifies HMAC-signed JWTs using raw UTF-8 secret bytes (never base64-decoded).
// Accepts HS256, HS384, and HS512 only; rejects none and asymmetric algorithms;
// enforces iss == expected issuer and exp.
type JWTVerifier struct {
	key    []byte
	issuer string
	parser *jwt.Parser
}

// NewJWTVerifier constructs a verifier for the given raw UTF-8 secret and issuer.
func NewJWTVerifier(secret, issuer string) (*JWTVerifier, error) {
	key := []byte(secret)
	if len(key) < 32 {
		return nil, fmt.Errorf("jwt secret must be at least 32 bytes, got %d", len(key))
	}
	if issuer == "" {
		return nil, errors.New("jwt issuer must not be empty")
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"HS256", "HS384", "HS512"}),
		jwt.WithIssuer(issuer),
		jwt.WithExpirationRequired(),
		jwt.WithJSONNumber(),
	)
	return &JWTVerifier{
		key:    key,
		issuer: issuer,
		parser: parser,
	}, nil
}

// Verify validates tokenString and returns extracted Claims.
func (v *JWTVerifier) Verify(tokenString string) (Claims, error) {
	mapClaims := jwt.MapClaims{}
	tok, err := v.parser.ParseWithClaims(tokenString, mapClaims, func(t *jwt.Token) (any, error) {
		switch t.Method.(type) {
		case *jwt.SigningMethodHMAC:
			return v.key, nil
		default:
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
	})
	if err != nil || !tok.Valid {
		return Claims{}, fmt.Errorf("invalid token: %w", err)
	}

	sub, _ := mapClaims["sub"].(string)
	role, _ := mapClaims["role"].(string)
	if role == "" && mapClaims["role"] != nil {
		role = fmt.Sprint(mapClaims["role"])
	}

	c := Claims{
		Subject: sub,
		Role:    role,
	}
	if uid, ok := mapClaims["uid"]; ok && uid != nil {
		switch val := uid.(type) {
		case json.Number:
			if n, err := val.Int64(); err == nil {
				c.UserID = n
				c.HasUserID = true
			}
		case float64:
			c.UserID = int64(val)
			c.HasUserID = true
		case string:
			if n, err := strconv.ParseInt(val, 10, 64); err == nil {
				c.UserID = n
				c.HasUserID = true
			}
		}
	}
	return c, nil
}
