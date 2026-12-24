package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// RequestedCheck is one answer somebody sent to a check, with what came of it. See README.md, "Requested checks".
type RequestedCheck struct {
	EscrowID       string
	Nonce          uint64
	Executor       string
	ClientKeyID    string
	AskedBy        string
	State          CheckState
	Reason         CheckNote
	Host           string
	HostSince      time.Time
	SilentCalls    int
	HostAnswers    map[string]string
	VotesValid     uint32
	VotesInvalid   uint32
	VoteThreshold  uint32
	Requests       int64
	ClientRequests int64
	Final          bool
	RequestedAt    time.Time
	Deadline       time.Time
	UpdatedAt      time.Time
}

const requestedCheckColumns = `escrow_id, nonce, executor, api_key_id, asked_by, state, reason, host, host_since, silent_calls, host_answers,
	votes_valid, votes_invalid, vote_threshold, requests, client_requests, final, requested_at, deadline, updated_at`

// SaveRequestedCheck writes the row unless it is final or its request counter moved past knownRequests, and reports whether it did.
func (s *Store) SaveRequestedCheck(ctx context.Context, check RequestedCheck, knownRequests int64) (bool, error) {
	answers, err := json.Marshal(check.HostAnswers)
	if err != nil {
		return false, fmt.Errorf("encoding the host answers of check %s/%d: %w", check.EscrowID, check.Nonce, err)
	}
	result, err := s.db.ExecContext(ctx, `
		INSERT INTO requested_checks (`+requestedCheckColumns+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(escrow_id, nonce) DO UPDATE SET
			executor = excluded.executor, api_key_id = excluded.api_key_id, asked_by = excluded.asked_by, state = excluded.state,
			reason = excluded.reason, host = excluded.host, host_since = excluded.host_since, silent_calls = excluded.silent_calls,
			host_answers = excluded.host_answers, votes_valid = excluded.votes_valid, votes_invalid = excluded.votes_invalid,
			vote_threshold = excluded.vote_threshold, requests = excluded.requests, client_requests = excluded.client_requests,
			final = excluded.final, requested_at = excluded.requested_at, deadline = excluded.deadline, updated_at = excluded.updated_at
		WHERE requested_checks.requests = ? AND requested_checks.final = 0`,
		check.EscrowID, check.Nonce, check.Executor, check.ClientKeyID, check.AskedBy, check.State, check.Reason,
		check.Host, FormatTime(check.HostSince), check.SilentCalls, string(answers), check.VotesValid, check.VotesInvalid, check.VoteThreshold,
		check.Requests, check.ClientRequests, check.Final,
		FormatTime(check.RequestedAt), FormatTime(check.Deadline), FormatTime(check.UpdatedAt), knownRequests)
	if err != nil {
		return false, fmt.Errorf("saving check %s/%d: %w", check.EscrowID, check.Nonce, err)
	}
	written, err := result.RowsAffected()
	return written > 0, err
}

func (s *Store) FindRequestedCheck(ctx context.Context, escrowID string, nonce uint64) (RequestedCheck, bool, error) {
	check, err := scanRequestedCheck(s.db.QueryRowContext(ctx,
		`SELECT `+requestedCheckColumns+` FROM requested_checks WHERE escrow_id = ? AND nonce = ?`, escrowID, nonce))
	if errors.Is(err, sql.ErrNoRows) {
		return RequestedCheck{}, false, nil
	}
	if err != nil {
		return RequestedCheck{}, false, fmt.Errorf("loading check %s/%d: %w", escrowID, nonce, err)
	}
	return check, true, nil
}

// UnsettledRequestedChecks lists the checks whose verdict can still change, oldest first.
func (s *Store) UnsettledRequestedChecks(ctx context.Context) ([]RequestedCheck, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+requestedCheckColumns+` FROM requested_checks WHERE final = 0 ORDER BY requested_at, escrow_id, nonce`)
	if err != nil {
		return nil, fmt.Errorf("listing unsettled checks: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var checks []RequestedCheck
	for rows.Next() {
		check, err := scanRequestedCheck(rows)
		if err != nil {
			return nil, fmt.Errorf("reading an unsettled check: %w", err)
		}
		checks = append(checks, check)
	}
	return checks, rows.Err()
}

// ClientCheckUse counts the checks a client has asked for of one executor's answers in one escrow, and the answers and videos that executor served it there.
func (s *Store) ClientCheckUse(ctx context.Context, clientKeyID, escrowID, executor string) (requested, served int64, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT
			(SELECT COALESCE(SUM(client_requests), 0) FROM requested_checks WHERE escrow_id = ?1 AND api_key_id = ?2 AND executor = ?3),
			(SELECT COUNT(*) FROM request_accounting WHERE escrow_id = ?1 AND api_key_id = ?2 AND winner_participant = ?3 AND outcome = ?4) +
			(SELECT COUNT(*) FROM generated_videos WHERE escrow_id = ?1 AND caller = ?2 AND participant = ?3 AND status = ?5)`,
		escrowID, clientKeyID, executor, string(RequestSettled), string(VideoCompleted)).Scan(&requested, &served)
	if err != nil {
		return 0, 0, fmt.Errorf("counting the checks of client %s: %w", clientKeyID, err)
	}
	return requested, served, nil
}

func (s *Store) DeleteRequestedChecksBefore(ctx context.Context, cutoff time.Time) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM requested_checks WHERE updated_at < ?`, FormatTime(cutoff))
	return err
}

func scanRequestedCheck(row interface{ Scan(...any) error }) (RequestedCheck, error) {
	var check RequestedCheck
	var answers, hostSince, requestedAt, deadline, updatedAt string
	if err := row.Scan(&check.EscrowID, &check.Nonce, &check.Executor, &check.ClientKeyID, &check.AskedBy, &check.State, &check.Reason,
		&check.Host, &hostSince, &check.SilentCalls, &answers, &check.VotesValid, &check.VotesInvalid, &check.VoteThreshold,
		&check.Requests, &check.ClientRequests, &check.Final, &requestedAt, &deadline, &updatedAt); err != nil {
		return RequestedCheck{}, err
	}
	if err := json.Unmarshal([]byte(answers), &check.HostAnswers); err != nil {
		return RequestedCheck{}, err
	}
	var errs [4]error
	check.HostSince, errs[0] = parseTime(hostSince)
	check.RequestedAt, errs[1] = parseTime(requestedAt)
	check.Deadline, errs[2] = parseTime(deadline)
	check.UpdatedAt, errs[3] = parseTime(updatedAt)
	return check, errors.Join(errs[:]...)
}
