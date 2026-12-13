// Package signature signs and verifies webhooks. The format follows Standard Webhooks
// (https://www.standardwebhooks.com/), see docs/webhooks-contract.md.
package signature

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

// Version is the prefix of every signature. A receiver ignores signatures with a version it does not know,
// so a new algorithm can be introduced later without breaking old receivers.
const Version = "v1"

// Tolerance is how far the timestamp of a request may be from the clock of the receiver, in either direction.
// It bounds how long a captured request stays replayable; the price is that the receiver's clock must be
// within five minutes of the real one.
const Tolerance = 5 * time.Minute

var (
	ErrBadTimestamp     = errors.New("webhook timestamp is not a number")
	ErrTimestampOutside = errors.New("webhook timestamp is outside the tolerance window")
	ErrNoValidSignature = errors.New("no signature matches")
)

// Sign returns the value of the Webhook-Signature header.
//
// The id is signed together with the timestamp and the body: without it, whoever holds one valid request could
// change the Webhook-Id header and make a receiver that drops duplicates by this header handle the event twice.
// The secret is used as it is, as UTF-8 bytes, with its whsec_ prefix: fewer steps to get wrong in another language.
func Sign(secret, id string, timestamp int64, body []byte) string {
	return Version + "," + base64.StdEncoding.EncodeToString(mac(secret, id, strconv.FormatInt(timestamp, 10), body))
}

// Verify checks the three headers of a request against the raw body. now is passed in, not read, so tests
// control the time. The comparison is constant-time: a comparison that stops at the first differing byte
// lets an attacker guess the signature byte by byte from the response time.
func Verify(secret, id, timestampHeader, signatureHeader string, body []byte, now time.Time) error {
	ts, err := strconv.ParseInt(timestampHeader, 10, 64)
	if err != nil {
		return ErrBadTimestamp
	}
	if d := now.Sub(time.Unix(ts, 0)); d > Tolerance || d < -Tolerance {
		return ErrTimestampOutside
	}
	want := mac(secret, id, timestampHeader, body)
	// The header may carry several signatures separated by spaces (a secret being replaced); one match is enough.
	for _, part := range strings.Fields(signatureHeader) {
		version, encoded, ok := strings.Cut(part, ",")
		if !ok || version != Version {
			continue
		}
		got, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			continue
		}
		if hmac.Equal(got, want) {
			return nil
		}
	}
	return ErrNoValidSignature
}

// The signed text is id "." timestamp "." body. The timestamp is taken as the receiver read it from the header,
// not re-formatted: "01" and "1" are different texts.
func mac(secret, id, timestamp string, body []byte) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(id))
	h.Write([]byte("."))
	h.Write([]byte(timestamp))
	h.Write([]byte("."))
	h.Write(body)
	return h.Sum(nil)
}
