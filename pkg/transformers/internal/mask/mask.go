// SPDX-License-Identifier: Apache-2.0

// Package mask wraps the go-masker functions that return their input unmasked
// when they do not recognise its format. It is shared by the masking
// transformer and the masking template function.
package mask

import (
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/ggwhite/go-masker"
)

const (
	// a 10 digit number, the longest go-masker masks, keeps its first 6 digits
	telephoneMaxVisible = 6
	telephoneMinMasked  = 4
)

var telephoneSeparators = strings.NewReplacer(" ", "", "(", "", ")", "", "-", "")

// Telephone masks a telephone number. go-masker only masks numbers that have 8
// or 10 characters without separators, any other length is masked here.
func Telephone(v string) string {
	number := telephoneSeparators.Replace(v)
	length := utf8.RuneCountInString(number)
	if length == 8 || length == 10 {
		return masker.Telephone(v)
	}
	return maskFrom(number, min(max(length-telephoneMinMasked, 0), telephoneMaxVisible))
}

// URL redacts the password of a URL. The password can only be located in a URL
// that parses and has a "//" after its scheme: "admin:secret@localhost" parses
// as scheme "admin" without user info. Any other value that contains an "@" may
// have a password, so it is masked entirely.
func URL(v string) string {
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "" && !strings.HasPrefix(v[len(u.Scheme):], "://")) {
		if strings.Contains(v, "@") {
			return maskFrom(v, 0)
		}
		return v
	}
	return u.Redacted()
}

// maskFrom replaces every character of v from index n onwards.
func maskFrom(v string, n int) string {
	for offset := range v {
		if n == 0 {
			return v[:offset] + strings.Repeat("*", utf8.RuneCountInString(v[offset:]))
		}
		n--
	}
	return v
}
