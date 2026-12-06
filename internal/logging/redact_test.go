package logging

import (
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestCredentialURLsAreRemovedFromNestedDiagnostics(t *testing.T) {
	err := errors.New(`request https://user:password@example.com/project-secret?api-key=query-secret failed; retry "https://backup.example.com/second-secret"`)
	safe := RedactError(err)
	require.ErrorIs(t, safe, err)
	for _, secret := range []string{"password", "user:", "project-secret", "query-secret", "second-secret"} {
		require.NotContains(t, safe.Error(), secret)
	}
	require.Contains(t, safe.Error(), "example.com")
}
