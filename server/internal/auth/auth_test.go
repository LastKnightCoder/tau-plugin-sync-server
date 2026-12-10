package auth

import "testing"

func TestTokensAuthorizeOnlyDeclaredNamespaces(t *testing.T) {
	authentication, err := NewStaticTokenAuth(map[string][]string{"token-a": {"private-a"}, "token-b": {"private-b", "shared"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, sample := range []struct {
		token, namespace string
		allowed          bool
	}{{"token-a", "private-a", true}, {"token-b", "shared", true}, {"token-a", "private-b", false}, {"", "private-a", false}, {"unknown", "shared", false}, {"token-b", "../private-b", false}} {
		if (authentication.Authorize(sample.token, sample.namespace) == nil) != sample.allowed {
			t.Fatal("namespace authorization mismatch")
		}
	}
}
