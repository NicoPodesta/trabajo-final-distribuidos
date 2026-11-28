package inner

import "trabajo-final-distribuidos/common/middleware"

const (
	ControlExchange   = "control"
	ControlRoutingKey = "control"
)

type ControlKind string

const (
	ControlAbort    ControlKind = "ABORT"
	ControlComplete ControlKind = "COMPLETE"
)

func SerializeControl(kind ControlKind, clientID string) middleware.Message {
	return middleware.Message{Body: string(kind) + " " + clientID}
}
