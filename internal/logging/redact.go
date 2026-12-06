package logging

import (
	"fmt"
	"net/url"
	"regexp"
)

// Endpoints often carry API keys in userinfo, paths or query strings. Retain only
// the scheme and authority in diagnostics; never require callers to know how a
// particular provider encodes its credentials.
var endpointPattern = regexp.MustCompile(`https?://[^\s"'<>\\]+`)

func Redact(s string) string {
	return endpointPattern.ReplaceAllStringFunc(s, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return "[redacted endpoint]"
		}
		return u.Scheme + "://" + u.Host + "/[redacted]"
	})
}
func RedactURLs(urls []string) []string {
	out := make([]string, len(urls))
	for i, u := range urls {
		out[i] = Redact(u)
	}
	return out
}

type redactedError struct{ err error }

func (e redactedError) Error() string { return Redact(e.err.Error()) }
func (e redactedError) Unwrap() error { return e.err }
func RedactError(err error) error {
	if err == nil {
		return nil
	}
	return redactedError{err}
}
func SafeValue(v any) string { return Redact(fmt.Sprint(v)) }
