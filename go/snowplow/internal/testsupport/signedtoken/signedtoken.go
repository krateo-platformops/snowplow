// Package signedtoken signs authn's tokens for tests, with the times a test
// needs and jwtutil.CreateToken does not give: one that has already expired
// (since plumbing v1.143.0 CreateToken refuses a duration that is not
// positive), and one with a chosen `iat`, or none (#1934). Imported only by
// tests.
//
// The claims are CreateToken's own, signed RS256 with the same kid header, so a
// validator sees exactly what authn would have issued at that time.
package signedtoken

import (
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/krateo-platformops/plumbing/jwtutil"
)

// Create is jwtutil.CreateToken that also accepts a duration that is not
// positive: the token was issued before it expired, a second earlier.
func Create(opts jwtutil.CreateTokenOptions) (string, error) {
	if opts.Duration > 0 {
		return jwtutil.CreateToken(opts)
	}
	exp := time.Now().Add(opts.Duration)
	return sign(opts, exp.Add(-time.Second), exp)
}

// CreateAt is the token jwtutil.CreateToken would have issued at iat, still
// valid opts.Duration from now. A zero iat leaves the claim out.
func CreateAt(opts jwtutil.CreateTokenOptions, iat time.Time) (string, error) {
	return sign(opts, iat, time.Now().Add(opts.Duration))
}

func sign(opts jwtutil.CreateTokenOptions, iat, exp time.Time) (string, error) {
	claims := jwtutil.KrateoClaims{
		UserInfo: jwtutil.UserInfo{Username: opts.Username, Groups: opts.Groups, Act: opts.Act, Principal: opts.Principal},
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "krateo.io",
			ExpiresAt: jwt.NewNumericDate(exp),
			Subject:   opts.Username,
		},
	}
	if !iat.IsZero() {
		claims.IssuedAt = jwt.NewNumericDate(iat)
		claims.NotBefore = jwt.NewNumericDate(iat)
	}
	if len(opts.Audience) > 0 {
		claims.Audience = jwt.ClaimStrings(opts.Audience)
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = opts.KeyID
	return tok.SignedString(opts.PrivateKey)
}
