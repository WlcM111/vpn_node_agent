package vpn_node_agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type StateRepository struct {
	path string
	mu   sync.Mutex
}

func NewStateRepository(path string) *StateRepository {
	return &StateRepository{path: path}
}

func newState(nodeID string) *AgentState {
	return &AgentState{
		Version:      currentStateVersion,
		NodeID:       nodeID,
		Profiles:     map[string]AppliedProfile{},
		SeenCommands: map[string]time.Time{},
		Traffic:      map[string]TrafficCounter{},
		UpdatedAt:    time.Now().UTC(),
	}
}

// setAside сохраняет нечитаемый файл рядом под другим именем и сообщает о нём.
func setAside(path string, cause error) error {
	kept := path + ".damaged-" + time.Now().UTC().Format("20060102150405")
	if err := os.Rename(path, kept); err != nil {
		return errors.Join(cause, err)
	}
	slog.Error("vpn-node-agent file is damaged, starting without it", "path", path, "kept", kept, "err", cause)
	return nil
}

func (r *StateRepository) Load(nodeID string) (*AgentState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	state := newState(nodeID)
	data, err := os.ReadFile(r.path)
	if err != nil {
		if os.IsNotExist(err) {
			return state, nil
		}
		return nil, fmt.Errorf("read state: %w", err)
	}
	if len(data) == 0 {
		return state, nil
	}
	if err := json.Unmarshal(data, state); err != nil {
		// Учётки в Xray живут независимо от этого файла, поэтому люди остаются на
		// связи. Начинаем с чистого состояния: центр увидит, что узел не держит
		// ключей, и пришлёт их заново. Отказ запускаться оставил бы узел без новых
		// ключей и без отзыва старых, пока файл не поправят руками.
		if err := setAside(r.path, err); err != nil {
			return nil, fmt.Errorf("decode state: %w", err)
		}
		return newState(nodeID), nil
	}
	if state.Version == 0 {
		state.Version = 1
	}
	if state.Version > currentStateVersion {
		backup := r.path + ".unsupported-version-" + time.Now().UTC().Format("20060102150405")
		_ = os.WriteFile(backup, data, 0o600)
		return nil, fmt.Errorf("unsupported state version %d (max known %d), backup saved to %s", state.Version, currentStateVersion, backup)
	}
	// Миграция v1 → v2: добавилось поле SeenCommands. Просто инициализируем пустой map.
	if state.Profiles == nil {
		state.Profiles = map[string]AppliedProfile{}
	}
	if state.SeenCommands == nil {
		state.SeenCommands = map[string]time.Time{}
	}
	if state.Traffic == nil {
		state.Traffic = map[string]TrafficCounter{}
	}
	state.NodeID = nodeID
	state.Version = currentStateVersion
	return state, nil
}

func (r *StateRepository) Save(state *AgentState) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if state.Profiles == nil {
		state.Profiles = map[string]AppliedProfile{}
	}
	if state.SeenCommands == nil {
		state.SeenCommands = map[string]time.Time{}
	}
	if state.Traffic == nil {
		state.Traffic = map[string]TrafficCounter{}
	}
	state.Version = currentStateVersion
	state.UpdatedAt = time.Now().UTC()
	dir := filepath.Dir(r.path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("mkdir state dir: %w", err)
	}
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode state: %w", err)
	}
	tmpFile, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil {
		return fmt.Errorf("create tmp state: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("chmod tmp state: %w", err)
	}
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write tmp state: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("sync tmp state: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close tmp state: %w", err)
	}
	if err := os.Rename(tmpPath, r.path); err != nil {
		return fmt.Errorf("rename state: %w", err)
	}
	tmpPath = ""
	return nil
}

func (r *StateRepository) CountEnabled(state *AgentState) int {
	if state == nil {
		return 0
	}
	cnt := 0
	for _, p := range state.Profiles {
		if p.Enabled {
			cnt++
		}
	}
	return cnt
}
