package transport

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	devtest "devshard/internal/testutil"
	"devshard/transport/rpcpb"
	"devshard/transport/rpcpb/rpcpbconnect"
)

func TestWatchReopen(t *testing.T) {
	require.True(t, watchReopen(nil))
	require.True(t, watchReopen(io.EOF))
	require.True(t, watchReopen(connect.NewError(connect.CodeFailedPrecondition, errors.New("host shutting down"))))
	require.False(t, watchReopen(connect.NewError(connect.CodeUnauthenticated, errors.New("session expired"))))
	require.False(t, watchReopen(connect.NewError(connect.CodeUnauthenticated, errors.New("invalid or expired session token"))))
	require.False(t, watchReopen(errWatchStale))
	require.False(t, watchReopen(connect.NewError(connect.CodeUnavailable, errors.New("unavailable"))))
	require.False(t, watchReopen(errWatchStreamCap))
}

func TestHostRenewalLost(t *testing.T) {
	require.True(t, hostRenewalLost(connect.NewError(connect.CodeUnauthenticated, errors.New("session expired"))))
	require.True(t, hostRenewalLost(connect.NewError(connect.CodeUnauthenticated, errors.New("handshake required"))))
	require.True(t, hostRenewalLost(connect.NewError(connect.CodeFailedPrecondition, errors.New("escrow is not open on this host"))))

	require.False(t, hostRenewalLost(nil))
	require.False(t, hostRenewalLost(connect.NewError(connect.CodeFailedPrecondition, errors.New("host shutting down"))))
	require.False(t, hostRenewalLost(connect.NewError(connect.CodeUnavailable, errors.New("chain unavailable"))))
	require.False(t, hostRenewalLost(connect.NewError(connect.CodeResourceExhausted, errors.New("too many attach attempts"))))
	require.False(t, hostRenewalLost(connect.NewError(connect.CodeUnauthenticated, errors.New("host_address does not match"))))
	require.False(t, hostRenewalLost(errors.New("dial tcp: connection refused")))
}

// Test flow:
// 1. Fill the only local stream slot, then start Watch on a fake clock.
// 2. Let 80ms pass and assert Watch is still waiting.
// 3. Close the connection and assert Watch returns.
func TestServeWatch_LocalStreamCapWaits(t *testing.T) {
	t.Cleanup(ResetOutboundPeerReleaseForTest)
	synctest.Test(t, func(t *testing.T) {
		ResetOutboundPeerReleaseForTest()
		pc := NewPeerConn(PeerConnConfig{
			HostAddress: "host",
			BackoffMin:  15 * time.Millisecond,
			BackoffMax:  time.Second,
			WatchStale:  time.Minute,
		})
		pc.streams.apply(&rpcpb.RateLimits{MaxStreams: 1})
		require.True(t, pc.acquireChatStream())

		done := make(chan error, 1)
		go func() {
			_, err := pc.serveWatch([]byte("token-bytes-012345"), time.Now().Add(time.Hour))
			done <- err
		}()
		time.Sleep(80 * time.Millisecond)
		synctest.Wait()
		require.Empty(t, done, "a full local stream slot must wait, not end Watch")
		pc.Close()
		require.Error(t, <-done)
	})
}

// cappedPeerAuthClient refuses every Watch with the host's watch cap and records when each one was asked. Its delays run on the synctest clock.
type cappedPeerAuthClient struct {
	rpcpbconnect.PeerAuthServiceClient
	retryAfter string
	watchTime  time.Duration
	attachTime time.Duration
	attaches   int
	watchedAt  []time.Time
}

func (c *cappedPeerAuthClient) Attach(context.Context, *connect.Request[rpcpb.AttachRequest]) (*connect.Response[rpcpb.AttachResponse], error) {
	c.attaches++
	time.Sleep(c.attachTime)
	return connect.NewResponse(&rpcpb.AttachResponse{
		SessionToken: []byte("token-bytes-renewed"),
		ExpiresAt:    time.Now().Add(time.Hour).Unix(),
	}), nil
}

func (c *cappedPeerAuthClient) Watch(context.Context, *connect.Request[rpcpb.WatchRequest]) (*connect.ServerStreamForClient[rpcpb.SessionEvent], error) {
	c.watchedAt = append(c.watchedAt, time.Now())
	time.Sleep(c.watchTime)
	err := connect.NewError(connect.CodeResourceExhausted, errors.New("too many concurrent watches"))
	if c.retryAfter != "" {
		err.Meta().Set("Retry-After", c.retryAfter)
	}
	return nil, err
}

// serveCappedWatch runs serveWatch against client inside a synctest bubble, asserts it is still running after observed, then closes the connection.
func serveCappedWatch(t *testing.T, client *cappedPeerAuthClient, tokenLife, observed time.Duration) {
	ResetOutboundPeerReleaseForTest()
	conn := NewPeerConn(PeerConnConfig{
		BaseURL:      "http://host.example",
		HostAddress:  "host",
		DoorEscrowID: "9801",
		Signer:       devtest.MustGenerateKey(t),
		DirectMux:    true,
		BackoffMin:   10 * time.Millisecond,
		BackoffMax:   20 * time.Millisecond,
		WatchStale:   time.Minute,
		Jitter:       func(wait time.Duration) time.Duration { return wait / 2 },
	})
	conn.authHost, conn.authDoor = client, client
	conn.authByDoor["9801"] = client
	ended := make(chan error, 1)
	go func() {
		_, err := conn.serveWatch([]byte("token-bytes-012345"), time.Now().Add(tokenLife))
		ended <- err
	}()
	time.Sleep(observed)
	synctest.Wait()
	require.Empty(t, ended, "a server Watch cap must keep the session and retry Watch")
	conn.Close()
	require.Error(t, <-ended)
}

// Test flow:
//  1. Classify the host's watch-cap refusal, another exhaustion, another code and no error.
//  2. Assert only the watch-cap refusal matches.
func TestIsServerWatchCap(t *testing.T) {
	require.True(t, isServerWatchCap(connect.NewError(connect.CodeResourceExhausted, errors.New("too many concurrent watches"))))
	require.False(t, isServerWatchCap(connect.NewError(connect.CodeResourceExhausted, errors.New("too many attach attempts"))))
	require.False(t, isServerWatchCap(connect.NewError(connect.CodeUnauthenticated, errors.New("too many concurrent watches"))))
	require.False(t, isServerWatchCap(nil))
}

// Test flow:
// 1. Serve Watch against a host that refuses it at its watch cap.
// 2. Let 300ms pass on the fake clock.
// 3. Assert Watch was asked again on the same token, with no new Attach.
func TestServeWatch_ServerWatchCapKeepsSession(t *testing.T) {
	t.Cleanup(ResetOutboundPeerReleaseForTest)
	synctest.Test(t, func(t *testing.T) {
		client := &cappedPeerAuthClient{}
		serveCappedWatch(t, client, time.Hour, 300*time.Millisecond)
		require.GreaterOrEqual(t, len(client.watchedAt), 2)
		require.Zero(t, client.attaches)
	})
}

// Test flow:
// 1. Refuse Watch at the cap with Retry-After of one second, and jitter that halves every wait.
// 2. Let 1.5s pass on the fake clock.
// 3. Assert the second Watch was asked exactly one second after the first.
func TestServeWatch_ServerWatchCapHonorsRetryAfterAcrossJitter(t *testing.T) {
	t.Cleanup(ResetOutboundPeerReleaseForTest)
	synctest.Test(t, func(t *testing.T) {
		client := &cappedPeerAuthClient{retryAfter: "1"}
		serveCappedWatch(t, client, time.Hour, 1500*time.Millisecond)
		require.Len(t, client.watchedAt, 2)
		require.Equal(t, time.Second, client.watchedAt[1].Sub(client.watchedAt[0]))
	})
}

// Test flow:
// 1. Start Watch on an expired token so a renewal runs beside the refused Watch.
// 2. Let 1.5s pass on the fake clock.
// 3. Assert one Attach happened and the next Watch still waited out Retry-After.
func TestServeWatch_RenewalWaitsForWatchRetryAfter(t *testing.T) {
	t.Cleanup(ResetOutboundPeerReleaseForTest)
	synctest.Test(t, func(t *testing.T) {
		client := &cappedPeerAuthClient{retryAfter: "1", watchTime: 50 * time.Millisecond, attachTime: 150 * time.Millisecond}
		serveCappedWatch(t, client, 0, 1500*time.Millisecond)
		require.Equal(t, 1, client.attaches)
		require.Len(t, client.watchedAt, 2)
		require.GreaterOrEqual(t, client.watchedAt[1].Sub(client.watchedAt[0]), time.Second)
	})
}
