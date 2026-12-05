package vpn_node_agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type watchableXray struct {
	*recordingXray
	wmu     sync.Mutex
	counts  map[string]int64
	present map[string]bool
	unavail bool
}

func (x *watchableXray) InboundUsersCount(_ context.Context, inboundTag string) (int64, error) {
	x.wmu.Lock()
	defer x.wmu.Unlock()
	if x.unavail {
		return 0, ErrXrayUnavailable
	}
	return x.counts[inboundTag], nil
}

func (x *watchableXray) InboundHasUser(_ context.Context, inboundTag, email string) (bool, error) {
	x.wmu.Lock()
	defer x.wmu.Unlock()
	if x.unavail {
		return false, ErrXrayUnavailable
	}
	return x.present[profileKey(inboundTag, email)], nil
}

func TestSaveAtomicCompactAndMode0600(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	repo := NewStateRepository(path)

	state := &AgentState{
		NodeID: "cas-main-1",
		Profiles: map[string]AppliedProfile{
			"vless-reality-in|u1@local": {
				TelegramID: 1, InboundTag: "vless-reality-in", Email: "u1@local",
				VLESSUUID: "11111111-2222-3333-4444-555555555555", Enabled: true, UpdatedAt: time.Now().UTC(),
			},
		},
	}
	if err := repo.Save(state); err != nil {
		t.Fatalf("Save: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %o, want 0600", info.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if strings.Contains(string(raw), "\n  ") {
		t.Errorf("state.json should be compact JSON without indentation")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Errorf("unexpected leftover temp files in %s: %v (err=%v)", dir, entries, err)
	}
	loaded, err := repo.Load("cas-main-1")
	if err != nil || len(loaded.Profiles) != 1 {
		t.Fatalf("Load: %v, profiles=%d", err, len(loaded.Profiles))
	}
}

func TestPruneDisabledProfilesAndForgetTrafficCounters(t *testing.T) {
	dir := t.TempDir()
	repo := NewStateRepository(filepath.Join(dir, "state.json"))
	queue, err := NewPendingQueue(filepath.Join(dir, "pending.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := NewAgent(Config{
		NodeID: "cas-main-1", ServerKey: "cas-main-1", ApplyMode: "api",
		DisabledProfileRetention: 24 * time.Hour,
	}, nil, nil, newRecordingXray(), repo, queue)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	agent.state.Profiles["vless-reality-in|stale@local"] = AppliedProfile{
		InboundTag: "vless-reality-in", Email: "stale@local", Enabled: false, UpdatedAt: now.Add(-48 * time.Hour),
	}
	agent.state.Profiles["vless-reality-in|recent-off@local"] = AppliedProfile{
		InboundTag: "vless-reality-in", Email: "recent-off@local", Enabled: false, UpdatedAt: now.Add(-2 * time.Hour),
	}
	agent.state.Profiles["vless-reality-in|active@local"] = AppliedProfile{
		InboundTag: "vless-reality-in", Email: "active@local", Enabled: true, UpdatedAt: now.Add(-72 * time.Hour),
	}
	agent.state.Traffic["stale@local"] = TrafficCounter{BaseDownlink: 100}
	agent.state.Traffic["recent-off@local"] = TrafficCounter{BaseDownlink: 200}
	agent.state.Traffic["active@local"] = TrafficCounter{BaseDownlink: 300}

	agent.pruneDisabledProfiles()
	agent.forgetTrafficCounters()

	if _, ok := agent.state.Profiles["vless-reality-in|stale@local"]; ok {
		t.Error("stale disabled profile was not pruned")
	}
	if _, ok := agent.state.Profiles["vless-reality-in|recent-off@local"]; !ok {
		t.Error("recently disabled profile should be kept until retention expires")
	}
	if _, ok := agent.state.Profiles["vless-reality-in|active@local"]; !ok {
		t.Error("enabled profile must never be pruned")
	}
	if _, ok := agent.state.Traffic["recent-off@local"]; ok {
		t.Error("traffic counter for disabled profile must be forgotten")
	}
	if _, ok := agent.state.Traffic["active@local"]; !ok {
		t.Error("traffic counter for active profile must be kept")
	}
}

func TestWatchdogRehydratesOnCountDropAndSampleMissing(t *testing.T) {
	dir := t.TempDir()
	repo := NewStateRepository(filepath.Join(dir, "state.json"))
	queue, err := NewPendingQueue(filepath.Join(dir, "pending.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	xray := &watchableXray{
		recordingXray: newRecordingXray(),
		counts:        map[string]int64{"vless-reality-in": 1}, // имитация 1 статического юзера после рестарта Xray
		present:       map[string]bool{},
	}
	agent, err := NewAgent(Config{NodeID: "cas-main-1", ServerKey: "cas-main-1", ApplyMode: "api"}, nil, nil, xray, repo, queue)
	if err != nil {
		t.Fatal(err)
	}

	future := time.Now().UTC().Add(24 * time.Hour)
	for _, em := range []string{"u1@local", "u2@local"} {
		agent.state.Profiles[profileKey("vless-reality-in", em)] = AppliedProfile{
			TelegramID: 1, InboundTag: "vless-reality-in", Email: em,
			VLESSUUID: "11111111-2222-3333-4444-555555555555", Enabled: true, AccessUntil: &future, UpdatedAt: time.Now().UTC(),
		}
	}

	if !agent.checkInboundWatchdog(context.Background()) {
		t.Fatal("watchdog should trigger when xray_count(1) < expected(2)")
	}
	_, ensured := xray.snapshot()
	if len(ensured) != 2 {
		t.Fatalf("expected 2 profiles rehydrated, got %d (%v)", len(ensured), ensured)
	}

	// Кейс 2: в state 1 юзер и в Xray count=1 (статический юзер), но sampleEmail отсутствует
	delete(agent.state.Profiles, profileKey("vless-reality-in", "u2@local"))
	xray.reset()
	if !agent.checkInboundWatchdog(context.Background()) {
		t.Fatal("watchdog should trigger when InboundHasUser is false even if count == 1")
	}
	_, ensured = xray.snapshot()
	if len(ensured) != 1 {
		t.Fatalf("expected 1 profile rehydrated, got %d", len(ensured))
	}

	// Кейс 3: всё на месте — реконсиляция не вызывается
	xray.reset()
	xray.wmu.Lock()
	xray.present[profileKey("vless-reality-in", "u1@local")] = true
	xray.wmu.Unlock()
	if agent.checkInboundWatchdog(context.Background()) {
		t.Fatal("watchdog must not trigger when count and user match")
	}

	// Кейс 4: Xray временно недоступен — пропускаем без ошибки
	xray.wmu.Lock()
	xray.unavail = true
	xray.wmu.Unlock()
	if agent.checkInboundWatchdog(context.Background()) {
		t.Fatal("watchdog must skip when Xray is unavailable")
	}
}
