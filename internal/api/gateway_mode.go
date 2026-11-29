package api

import "maas-smart-gateway/internal/config"

// SetGatewayMode atomically changes the mode taken by new requests.
func (s *Server) SetGatewayMode(mode config.GatewayMode) {
	if mode.Valid() {
		s.mode.Store(&mode)
	}
}

func (s *Server) gatewayMode() config.GatewayMode {
	if mode := s.mode.Load(); mode != nil {
		return *mode
	}
	return ""
}
