package transport

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	"devshard/host"
	"devshard/logging"
	"devshard/observability"
	"devshard/transport/rpcpb"
	"devshard/transport/rpcpb/rpcpbconnect"
	"devshard/types"
)

// ErrRequestCheckUnsupported means the host runs a build without RequestCheck, so another host has to be asked.
var ErrRequestCheckUnsupported = errors.New("host does not support requested checks")

// ServeRequestCheck applies the catch-up diffs and answers whether this host checks the inference. Callers allow the escrow owner only.
func (s *Server) ServeRequestCheck(inferenceID uint64, diffs []types.Diff) host.CheckAnswer {
	if !s.host.CompletionRequestsEnabled() {
		logging.Debug("ServeRequestCheck: devshard_requests_enabled=false", "subsystem", "server")
		observability.IncRequestedCheck(host.CheckAnswerUnavailable.String())
		return host.CheckAnswerUnavailable
	}
	if len(diffs) > 0 {
		s.host.ApplyCatchUpDiffs(diffs)
	}
	return s.host.RequestCheck(inferenceID)
}

// RequestCheck asks the host to check another host's finished answer. A nil error with CheckAnswerTaken means the check is queued; its result arrives as a MsgValidation or MsgValidationVote in the host's mempool. A call repeated after a lost reply answers CheckAnswerAlreadyChecked.
func (c *RPCClient) RequestCheck(ctx context.Context, inferenceID uint64, diffs []types.Diff) (answer host.CheckAnswer, err error) {
	req := &rpcpb.RequestCheckRequest{InferenceId: inferenceID}
	for _, d := range diffs {
		diff, err := DiffToProto(d)
		if err != nil {
			return host.CheckAnswerUnspecified, fmt.Errorf("encode diff %d: %w", d.Nonce, err)
		}
		req.Diffs = append(req.Diffs, diff)
	}
	payload, err := proto.Marshal(req)
	if err != nil {
		return host.CheckAnswerUnspecified, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.config.VerifyTimeout)
	defer cancel()
	err = c.rpcAttempt(ctx, rpcpbconnect.SessionServiceRequestCheckProcedure, func() error {
		env, err := c.signEnvelope(payload)
		if err != nil {
			return err
		}
		creq, err := tokenRequest(ctx, c, env)
		if err != nil {
			return err
		}
		resp, err := c.sessionLargeClient().RequestCheck(ctx, creq)
		if err != nil {
			return err
		}
		answer = host.CheckAnswer(resp.Msg.GetAnswer())
		return nil
	})
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return host.CheckAnswerUnspecified, fmt.Errorf("%w: %w", ErrRequestCheckUnsupported, err)
	}
	if err != nil {
		return host.CheckAnswerUnspecified, fmt.Errorf("request-check: %w", err)
	}
	return answer, nil
}
