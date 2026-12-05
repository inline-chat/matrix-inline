package main

import (
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"

	"github.com/inline-chat/matrix-inline/pkg/connector"
)

// Build metadata filled by release builds with -X linker flags.
var (
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

func main() {
	// Lossless Inline events are acknowledged only after mautrix has finished
	// handling them, so the connector turns the portal event buffer off when
	// it initializes (see InlineConnector.Init).
	//
	// A slow synchronous handler must never be acknowledged while it is still
	// running. Transport cancellation/timeouts remain responsible for failures.
	bridgev2.EventHandlingTimeoutTicks = int(^uint(0) >> 1)

	m := mxmain.BridgeMain{
		Name:        "matrix-inline",
		Description: "A Matrix-Inline bridge",
		URL:         "https://github.com/inline-chat/matrix-inline",
		Version:     "0.2.0",
		Connector:   &connector.InlineConnector{},
	}
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
