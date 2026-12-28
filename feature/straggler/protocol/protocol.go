// Package protocol defines the wire contract between a center node and host
// daemons. Both sides reject peers that do not advertise the exact same
// version: old binaries are intentionally incompatible so a partial rollout
// fails loudly instead of silently using legacy behavior.
package protocol

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
)

const (
	// Version is the only protocol version this build speaks. Bump it whenever
	// the center/daemon HTTP contract changes incompatibly.
	Version = 3

	// Header is sent on every center <-> daemon HTTP request and response.
	Header = "X-CATHelper-Protocol"

	// Roles identify which side of the protocol answered a probe.
	DaemonRole = "host-daemon"
	CenterRole = "center"
)

// Value is the canonical header value for Version.
var Value = strconv.Itoa(Version)

// Set writes the current protocol version header.
func Set(h http.Header) {
	h.Set(Header, Value)
}

// Check reports whether h carries the exact protocol version.
func Check(h http.Header) bool {
	return h.Get(Header) == Value
}

// ErrIncompatible is returned whenever a peer speaks another protocol version.
var ErrIncompatible = errors.New(errorMessage())

func errorMessage() string {
	return fmt.Sprintf("incompatible protocol: center and host daemon must both run protocol %d; update and restart both sides", Version)
}

// IncompatibleMessage is the user-facing error for a version mismatch.
func IncompatibleMessage() string {
	return errorMessage()
}

// ValidVersion reports whether v is the current numeric protocol version.
func ValidVersion(v int) bool {
	return v == Version
}
