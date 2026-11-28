package gateway

import (
	"log/slog"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
)

func (h *ClientHandler) publishControl(clientID string, completed bool) {
	if h.controlExchange == nil {
		return
	}
	kind := inner.ControlAbort
	if completed {
		kind = inner.ControlComplete
	}
	if err := h.controlExchange.Send(inner.SerializeControl(kind, clientID)); err != nil {
		slog.Error("While publishing control message", "clientID", clientID, "kind", kind, "err", err)
		return
	}
	slog.Info("Control message published", "clientID", clientID, "kind", kind)
}
