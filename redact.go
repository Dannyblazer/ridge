package main

import "regexp"

var secrets = []struct {
	re   *regexp.Regexp
	with string
}{
	{regexp.MustCompile(`(?i)("[^"]*(?:token|password|secret|otp|code|pin|email|phone|cookie|authorization|key)[^"]*"\s*:\s*)("(?:\\.|[^"\\])*"?|\d+)`), `${1}"[redacted]"`},
	{regexp.MustCompile(`(?i)((?:token|password|secret|otp|code|key|email|phone)=)[^&\s"]+`), `${1}[redacted]`},
	{regexp.MustCompile(`(?i)bearer\s+[\w.~+/=-]+|eyJ[\w-]+\.[\w-]+\.[\w-]*`), `[redacted]`},
	{regexp.MustCompile(`[\w.+-]+@[\w-]+\.[\w.-]+`), `[redacted]`},
}

// redact masks common secrets and personal data. It is pattern-based, not a guarantee.
func redact(s string) string {
	for _, x := range secrets {
		s = x.re.ReplaceAllString(s, x.with)
	}
	return s
}
