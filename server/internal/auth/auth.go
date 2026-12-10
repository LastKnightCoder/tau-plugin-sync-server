package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"regexp"
)

var ErrDenied = errors.New("unauthorized")
var namespacePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func ValidNamespace(value string) bool { return namespacePattern.MatchString(value) }

type Authenticator interface {
	Authorize(token, namespace string) error
}
type credential struct {
	digest     [32]byte
	namespaces map[string]bool
}
type StaticTokenAuth struct{ credentials []credential }

func NewStaticTokenAuth(tokens map[string][]string) (*StaticTokenAuth, error) {
	if len(tokens) == 0 {
		return nil, errors.New("missing_credentials")
	}
	result := &StaticTokenAuth{}
	for token, names := range tokens {
		if token == "" || len(names) == 0 {
			return nil, errors.New("invalid_credentials")
		}
		item := credential{digest: sha256.Sum256([]byte(token)), namespaces: map[string]bool{}}
		for _, name := range names {
			if !ValidNamespace(name) {
				return nil, errors.New("invalid_namespace")
			}
			item.namespaces[name] = true
		}
		result.credentials = append(result.credentials, item)
	}
	return result, nil
}
func (a *StaticTokenAuth) Authorize(token, namespace string) error {
	digest := sha256.Sum256([]byte(token))
	allowed := 0
	for _, item := range a.credentials {
		matched := subtle.ConstantTimeCompare(digest[:], item.digest[:])
		scope := 0
		if item.namespaces[namespace] {
			scope = 1
		}
		allowed |= matched & scope
	}
	if allowed != 1 || !ValidNamespace(namespace) {
		return ErrDenied
	}
	return nil
}
