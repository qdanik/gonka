package api

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"devshard/cmd/gateway/store"
)

const askedByOperator = "operator"

// RequestedChecks sends finished answers to another host for a check; *checks.Service satisfies it.
type RequestedChecks interface {
	Request(ctx context.Context, escrowID string, nonce uint64) (store.RequestedCheck, error)
	Find(ctx context.Context, escrowID string, nonce uint64) (store.RequestedCheck, bool, error)
}

type requestedCheckResponse struct {
	EscrowID      string            `json:"escrow_id"`
	Nonce         uint64            `json:"nonce"`
	State         store.CheckState  `json:"state"`
	Reason        store.CheckNote   `json:"reason,omitempty"`
	VotesValid    uint32            `json:"votes_valid"`
	VotesInvalid  uint32            `json:"votes_invalid"`
	VoteThreshold uint32            `json:"vote_threshold"`
	RequestedAt   string            `json:"requested_at"`
	UpdatedAt     string            `json:"updated_at"`
	Executor      string            `json:"executor"`
	AskedBy       string            `json:"asked_by"`
	Requests      int64             `json:"requests"`
	HostAnswers   map[string]string `json:"host_answers"`
}

func requestedCheckView(check store.RequestedCheck) requestedCheckResponse {
	return requestedCheckResponse{
		EscrowID: check.EscrowID, Nonce: check.Nonce, State: check.State, Reason: check.Reason,
		VotesValid: check.VotesValid, VotesInvalid: check.VotesInvalid, VoteThreshold: check.VoteThreshold,
		RequestedAt: check.RequestedAt.UTC().Format(time.RFC3339), UpdatedAt: check.UpdatedAt.UTC().Format(time.RFC3339),
		Executor: check.Executor, AskedBy: askedByOperator, Requests: check.Requests, HostAnswers: check.HostAnswers,
	}
}

func (s *Server) requestedCheckRoutes() []route {
	if s.checks == nil {
		return nil
	}
	return []route{
		{pattern: "/v1/admin/devshards/{id}/checks/{nonce}", label: "/v1/admin/devshards/{id}/checks/{nonce}", admin: true, alwaysOn: true, handler: s.handleAdminRequestedCheck},
	}
}

func (s *Server) handleAdminRequestedCheck(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodPost, http.MethodGet, http.MethodHead) {
		return
	}
	escrowID := r.PathValue("id")
	nonce, err := strconv.ParseUint(r.PathValue("nonce"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "nonce must be a whole number")
		return
	}
	if r.Method == http.MethodPost {
		auditAdmin("answer sent to a check", "escrow", escrowID, "nonce", nonce)
		check, err := s.checks.Request(r.Context(), escrowID, nonce)
		if err != nil {
			s.writeCheckFailure(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, requestedCheckView(check))
		return
	}
	check, found, err := s.checks.Find(r.Context(), escrowID, nonce)
	if err != nil {
		s.writeCheckFailure(w, err)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "no check was requested for this answer")
		return
	}
	writeJSON(w, http.StatusOK, requestedCheckView(check))
}
