package gateway

import (
	"log/slog"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
)

func (h *ClientHandler) publishControl(clientID string, completed bool) bool {
	kind := inner.ControlAbort
	if completed {
		kind = inner.ControlComplete
	}
	if err := h.controlExchange.Send(inner.SerializeControl(kind, clientID)); err != nil {
		slog.Error("While publishing control message", "clientID", clientID, "kind", kind, "err", err)
		return false
	}
	slog.Info("Control message published", "clientID", clientID, "kind", kind)
	return true
}

func (h *ClientHandler) abortLeftOpenSessions() error {
	count, err := h.sessions.abandonAll(func(clientID string) error {
		if err := h.controlExchange.Send(inner.SerializeControl(inner.ControlAbort, clientID)); err != nil {
			return err
		}
		slog.Info("Aborted session left open by a previous run", "clientID", clientID)
		return nil
	})
	if err != nil {
		return err
	}
	if count > 0 {
		slog.Info("Aborted sessions left open by a previous run", "count", count)
	}
	return nil
}
