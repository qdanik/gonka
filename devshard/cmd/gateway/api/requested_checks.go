package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"devshard/cmd/gateway/checks"
	"devshard/cmd/gateway/internal/logkey"
	"devshard/cmd/gateway/store"
	"devshard/logging"
)

// RequestedChecks sends finished answers to another host for a check; *checks.Service satisfies it.
type RequestedChecks interface {
	Request(ctx context.Context, order checks.Order) (store.RequestedCheck, error)
	Find(ctx context.Context, escrowID string, nonce uint64) (store.RequestedCheck, bool, error)
}

type checkVerdict struct {
	State         store.CheckState `json:"state"`
	Reason        store.CheckNote  `json:"reason,omitempty"`
	VotesValid    uint32           `json:"votes_valid"`
	VotesInvalid  uint32           `json:"votes_invalid"`
	VoteThreshold uint32           `json:"vote_threshold"`
	RequestedAt   string           `json:"requested_at"`
	UpdatedAt     string           `json:"updated_at"`
}

type operatorCheckResponse struct {
	EscrowID string `json:"escrow_id"`
	Nonce    uint64 `json:"nonce"`
	checkVerdict
	Executor    string            `json:"executor"`
	AskedBy     string            `json:"asked_by"`
	Requests    int64             `json:"requests"`
	HostAnswers map[string]string `json:"host_answers"`
}

type clientCheckResponse struct {
	RequestID string `json:"request_id"`
	checkVerdict
}

func verdictOf(check store.RequestedCheck) checkVerdict {
	return checkVerdict{
		State: check.State, Reason: check.Reason,
		VotesValid: check.VotesValid, VotesInvalid: check.VotesInvalid, VoteThreshold: check.VoteThreshold,
		RequestedAt: check.RequestedAt.UTC().Format(time.RFC3339), UpdatedAt: check.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func operatorCheck(check store.RequestedCheck) any {
	return operatorCheckResponse{
		EscrowID: check.EscrowID, Nonce: check.Nonce, checkVerdict: verdictOf(check), Executor: check.Executor,
		AskedBy: check.AskedBy, Requests: check.Requests, HostAnswers: check.HostAnswers,
	}
}

func (s *Server) requestedCheckRoutes() []route {
	if s.checks == nil {
		return nil
	}
	return []route{
		{pattern: "/v1/requests/{id}/check", label: "/v1/requests/{id}/check", handler: s.handleClientCheck(s.servedRequest)},
		{pattern: "/v1/videos/{id}/check", label: "/v1/videos/{id}/check", handler: s.handleClientCheck(s.servedVideo)},
		{pattern: "/v1/admin/devshards/{id}/checks/{nonce}", label: "/v1/admin/devshards/{id}/checks/{nonce}", admin: true, alwaysOn: true, handler: s.handleAdminRequestedCheck},
	}
}

func (s *Server) handleAdminRequestedCheck(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodPost, http.MethodGet, http.MethodHead) {
		return
	}
	nonce, err := strconv.ParseUint(r.PathValue("nonce"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "nonce must be a whole number")
		return
	}
	if r.Method == http.MethodPost {
		auditAdmin("answer sent to a check", "escrow", r.PathValue("id"), "nonce", nonce)
	}
	s.serveCheck(w, r, checks.Order{EscrowID: r.PathValue("id"), Nonce: nonce}, operatorCheck)
}

type findServed func(ctx context.Context, id, caller string) (order checks.Order, found bool, err error)

func (s *Server) servedRequest(ctx context.Context, id, caller string) (checks.Order, bool, error) {
	record, found, err := s.accounting.Find(ctx, id)
	isServed := found && record.APIKeyID == caller && record.Outcome == store.RequestSettled && record.WinnerNonce != 0
	return checks.Order{EscrowID: record.EscrowID, Nonce: record.WinnerNonce, ClientKeyID: caller}, isServed, err
}

func (s *Server) servedVideo(ctx context.Context, id, caller string) (checks.Order, bool, error) {
	video, found, err := s.videos.Find(ctx, id)
	isServed := found && video.Caller == caller && video.Status == store.VideoCompleted
	return checks.Order{EscrowID: video.EscrowID, Nonce: video.Nonce, ClientKeyID: caller}, isServed, err
}

func (s *Server) handleClientCheck(find findServed) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowMethods(w, r, http.MethodPost, http.MethodGet, http.MethodHead) {
			return
		}
		identity := s.resolveCredentials(r)
		if identity.caller() == callerAnonymous {
			s.writeErrorFor(w, &AccessDeniedError{Message: "checking an answer requires the API key it was requested with"})
			return
		}
		id := r.PathValue("id")
		order, found, err := find(r.Context(), id, identity.caller())
		if err != nil {
			s.writeCheckFailure(w, r, order, err)
			return
		}
		// One answer for an unknown id, another client's and one nobody was served, so the reply tells a stranger nothing.
		if !found {
			writeError(w, http.StatusNotFound, "no such answer")
			return
		}
		s.serveCheck(w, r, order, func(check store.RequestedCheck) any {
			return clientCheckResponse{RequestID: id, checkVerdict: verdictOf(check)}
		})
	}
}

func (s *Server) serveCheck(w http.ResponseWriter, r *http.Request, order checks.Order, render func(store.RequestedCheck) any) {
	if r.Method == http.MethodPost {
		check, err := s.checks.Request(r.Context(), order)
		if err != nil {
			s.writeCheckFailure(w, r, order, err)
			return
		}
		writeJSON(w, http.StatusAccepted, render(check))
		return
	}
	check, found, err := s.checks.Find(r.Context(), order.EscrowID, order.Nonce)
	if err != nil {
		s.writeCheckFailure(w, r, order, err)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "no check was requested for this answer")
		return
	}
	writeJSON(w, http.StatusOK, render(check))
}

func (s *Server) writeCheckFailure(w http.ResponseWriter, r *http.Request, order checks.Order, err error) {
	isRefusal := errors.Is(err, checks.ErrUnknownAnswer) || errors.Is(err, checks.ErrUnknownEscrow) || errors.Is(err, checks.ErrClientBudgetSpent)
	isClient := order.ClientKeyID != ""
	switch {
	case isRefusal:
		s.writeErrorFor(w, err)
	case isClient:
		// The cause can be a database's own words, which only the operator may read.
		logging.Warn("requested check failed", logkey.Request, r.PathValue("id"), logkey.Error, err)
		writeError(w, http.StatusInternalServerError, "the gateway cannot use its records of checks now")
	default:
		writeControlFailure(w, err)
	}
}
