package environment

import (
	"errors"
	"os"
	"strings"
)

type CredentialResolver interface {
	Resolve(ref string) (string, error)
}

type EnvCredentials struct {
	Lookup func(string) (string, bool)
}

func (r EnvCredentials) Resolve(ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	if err := ValidateCredentialRef(ref); err != nil {
		return "", err
	}
	lookup := r.Lookup
	if lookup == nil {
		lookup = os.LookupEnv
	}
	value, ok := lookup(strings.TrimPrefix(ref, "env:"))
	if !ok || strings.TrimSpace(value) == "" {
		return "", errors.New("credential reference is not available in this deployment")
	}
	return strings.TrimSpace(value), nil
}
