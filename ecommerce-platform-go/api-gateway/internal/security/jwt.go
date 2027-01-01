package security

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/golang-jwt/jwt/v5"
)

// Claims contains the verified JWT claims propagated as informational X-Auth-* headers.
type Claims struct {
	Subject   string
	Role      string
	UserID    string
	HasUserID bool
}

// JWTVerifier verifies HMAC-signed JWTs using raw UTF-8 secret bytes (never base64-decoded).
// Accepts HS256, HS384, and HS512 only; enforces issuer and expiration.
type JWTVerifier struct {
	key    []byte
	issuer string
	parser *jwt.Parser
}

// NewJWTVerifier constructs a verifier for the given raw UTF-8 secret and expected issuer.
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

// Verify parses and validates tokenString. Returns an error for invalid, expired,
// wrong-issuer, or unsupported-algorithm tokens (including alg=none and asymmetric algs).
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
		c.HasUserID = true
		switch val := uid.(type) {
		case json.Number:
			c.UserID = val.String()
		case float64:
			c.UserID = strconv.FormatInt(int64(val), 10)
		case string:
			c.UserID = val
		default:
			c.UserID = fmt.Sprint(val)
		}
	}
	return c, nil
}
