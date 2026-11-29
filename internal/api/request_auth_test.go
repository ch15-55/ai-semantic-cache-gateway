package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAPIKeyDigestAuthentication(t *testing.T) {
	s := &Server{
		keys:      hashAPIKeys(map[string]struct{}{"business-long": {}, "business": {}}),
		adminKeys: hashAPIKeys(map[string]struct{}{"operator": {}}),
	}
	for _, test := range []struct {
		header, value string
		api, admin    bool
	}{
		{"Authorization", "Bearer business-long", true, false},
		{"api-key", "business", true, false},
		{"x-api-key", "business-longer", false, false},
		{"api-key", "busines", false, false},
		{"x-api-key", "operator", false, true},
		{"Authorization", "Bearer operatoR", false, false},
		{"api-key", "", false, false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set(test.header, test.value)
		if (s.authorize(r) == nil) != test.api || (s.authorizeAdmin(r) == nil) != test.admin {
			t.Errorf("%s %q: wrong business or management decision", test.header, test.value)
		}
	}
}
