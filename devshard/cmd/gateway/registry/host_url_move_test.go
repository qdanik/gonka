package registry_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"common/httpguard"

	devshardpkg "devshard"
	"devshard/bridge"
	"devshard/cmd/devshardd/session"
	"devshard/cmd/gateway/registry"
	"devshard/internal/testutil"
	"devshard/storage"
	"devshard/stub"
	"devshard/user"
)

type movingHostBridge struct {
	bridge.MainnetBridge
	creator string
	host    string
	url     atomic.Pointer[string]
}

func (b *movingHostBridge) GetEscrow(id string) (*bridge.EscrowInfo, error) {
	return &bridge.EscrowInfo{EscrowID: id, EpochID: 7, Amount: 100000, CreatorAddress: b.creator, Slots: []string{b.host}, TokenPrice: 1}, nil
}

func (b *movingHostBridge) GetHostInfo(address string) (*bridge.HostInfo, error) {
	return &bridge.HostInfo{Address: address, URL: *b.url.Load()}, nil
}

func (b *movingHostBridge) VerifyWarmKey(string, string) (bool, error) { return false, nil }

func (b *movingHostBridge) GetValidationThreshold(uint64, string) (*bridge.Decimal, error) {
	return nil, bridge.ErrNotImplemented
}

type drainedCloses struct{ closed chan error }

func (drainedCloses) EscrowServing(string, string)                {}
func (drainedCloses) EscrowRetired(string)                        {}
func (drainedCloses) EscrowRetiredDraining(string, int64)         {}
func (d drainedCloses) DrainingEscrowClosed(_ string, err error)  { d.closed <- err }
func (drainedCloses) RetirementPendingFlushed(string, int, error) {}
func (drainedCloses) SettlementUnverifiable(string, uint64, error) {
}

type movedHost struct {
	registry *registry.Registry
	drained  drainedCloses
	move     func()
}

func newMovedHost(t *testing.T, escrows ...string) *movedHost {
	t.Helper()
	httpguard.SetAllowPrivate(true)
	t.Cleanup(func() { httpguard.SetAllowPrivate(false) })
	hostSigner := testutil.MustGenerateKey(t)
	owner := testutil.MustGenerateKey(t)
	chain := &movingHostBridge{creator: owner.Address(), host: hostSigner.Address()}

	store, err := storage.NewSQLite(filepath.Join(t.TempDir(), "host.db"))
	require.NoError(t, err)
	manager := session.NewHostManager(store, hostSigner, stub.NewInferenceEngine(), stub.NewValidationEngine(), nil, testutil.RuntimeTestVersion, chain, nil, nil)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	t.Cleanup(manager.WaitRecoveryRepairs)
	prefix := devshardpkg.VersionedRoutePrefix(testutil.RuntimeTestVersion)
	serve := func() (string, func()) {
		router := echo.New()
		manager.Register(router.Group(prefix))
		server := httptest.NewServer(router)
		stop := func() {
			server.CloseClientConnections()
			server.Close()
		}
		t.Cleanup(stop)
		return server.URL, stop
	}
	oldURL, stopOld := serve()
	newURL, _ := serve()
	chain.url.Store(&oldURL)

	drained := drainedCloses{closed: make(chan error, len(escrows)+1)}
	dir := t.TempDir()
	reg := registry.New(registry.Deps{Narrator: drained, ServingSessions: func(_ context.Context, id string) (registry.EscrowSession, error) {
		userSession, machine, err := user.NewHTTPSession(user.HTTPSessionConfig{
			PrivateKeyHex: owner.PrivateKeyHex(), EscrowID: id, Bridge: chain, RoutePrefix: prefix,
			StoragePath: filepath.Join(dir, id), OpenAbsentHostsAsDeadSlots: true, DisableHeightSyncHeartbeat: true,
		})
		if err != nil {
			return nil, err
		}
		return registry.NewSessionHandle(userSession, machine), nil
	}})
	t.Cleanup(func() { require.NoError(t, reg.Close()) })
	reg.ShareChainMaxNonce(100000)
	for _, id := range escrows {
		require.NoError(t, reg.Add(context.Background(), id, "model"))
	}
	return &movedHost{registry: reg, drained: drained, move: func() {
		chain.url.Store(&newURL)
		stopOld()
	}}
}

func (m *movedHost) finalize(t *testing.T, id string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	return m.registry.Finalize(ctx, id)
}

// Test flow:
//  1. Open three escrows on one host, then move the host to a new address.
//  2. Retire one idle escrow, as settlement does, and finalize it.
//  3. Assert it settles while the other escrows still hold the connection to the old address.
func TestIdleEscrowSettlesAfterItsHostMoved(t *testing.T) {
	host := newMovedHost(t, "201", "202", "203")
	host.move()
	require.NoError(t, host.registry.Retire("201"))

	require.NoError(t, host.finalize(t, "201"))
}

// Test flow:
//  1. Open two escrows, hold one for a vote, then move the host.
//  2. Retire the held escrow, release the hold and wait for the registry to close its session.
//  3. Assert the escrow settles at the new address.
func TestEscrowHeldDuringAHostMoveSettlesOnceReleased(t *testing.T) {
	host := newMovedHost(t, "501", "502")
	_, release, ok := host.registry.HoldForVote("501")
	require.True(t, ok)
	host.move()
	require.NoError(t, host.registry.Retire("501"))
	release()
	select {
	case closeErr := <-host.drained.closed:
		require.NoError(t, closeErr)
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for the released escrow 501 to close")
	}

	require.NoError(t, host.finalize(t, "501"))
}

// Test flow:
//  1. Open an escrow, move the host, then open a new escrow while the old one is still open.
//  2. Finalize the new escrow on the session it opened with.
//  3. Assert it reaches the host at the new address.
func TestNewEscrowReachesAMovedHost(t *testing.T) {
	host := newMovedHost(t, "401")
	host.move()
	require.NoError(t, host.registry.Add(context.Background(), "403", "model"))

	require.NoError(t, host.finalize(t, "403"))
}
