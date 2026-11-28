package inner

import (
	"fmt"
	"strings"

	"trabajo-final-distribuidos/common/middleware"
)

const (
	ControlExchange   = "control"
	ControlRoutingKey = "control"
)

type ControlKind string

const (
	ControlAbort    ControlKind = "ABORT"
	ControlComplete ControlKind = "COMPLETE"
)

func ControlQueueName(replica string) string {
	return "control_" + replica
}

func SerializeControl(kind ControlKind, clientID string) middleware.Message {
	return middleware.Message{Body: string(kind) + " " + clientID}
}

func DeserializeControl(msg middleware.Message) (ControlKind, string, error) {
	kind, clientID, found := strings.Cut(msg.Body, " ")
	if !found || clientID == "" {
		return "", "", fmt.Errorf("malformed control message %q", msg.Body)
	}
	switch ControlKind(kind) {
	case ControlAbort, ControlComplete:
		return ControlKind(kind), clientID, nil
	}
	return "", "", fmt.Errorf("unknown control kind %q", kind)
}
