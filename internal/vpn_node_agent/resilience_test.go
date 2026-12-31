package vpn_node_agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type recordingPublisher struct{ got chan string }

func (p *recordingPublisher) PublishJSON(_ context.Context, _, key string, _ any) error {
	p.got <- key
	return nil
}
func (p *recordingPublisher) Reset() {}

// Подтверждение ключа уходит сразу, а не когда публикатор в очередной раз
// заглянет в очередь: пока его нет, приложение ждёт серверы.
func TestPendingEventIsPublishedAtOnce(t *testing.T) {
	q, err := NewPendingQueue(filepath.Join(t.TempDir(), "pending.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	pub := &recordingPublisher{got: make(chan string, 1)}
	q.producer = pub
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		q.RunPublisher(ctx)
	}()
	defer func() { // очередь пишет в каталог теста, пока публикатор не остановился
		cancel()
		<-stopped
	}()
	time.Sleep(2 * time.Second) // публикатор успел уйти в длинную паузу

	start := time.Now()
	if err := q.Enqueue("vpn.events", "node", map[string]string{"type": "vpn.node_user_synced"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pub.got:
	case <-time.After(5 * time.Second):
		t.Fatal("событие не опубликовано")
	}
	if waited := time.Since(start); waited > 150*time.Millisecond {
		t.Fatalf("событие ждало %v", waited)
	}
}

// Испорченный файл не должен оставлять узел без агента.
func TestDamagedFilesDoNotStopTheAgent(t *testing.T) {
	dir := t.TempDir()
	statePath, pendingPath := filepath.Join(dir, "state.json"), filepath.Join(dir, "pending_events.json")
	for _, p := range []string{statePath, pendingPath} {
		if err := os.WriteFile(p, []byte(`{"profiles": {"in|tg-1": {"enab`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	state, err := NewStateRepository(statePath).Load("n1")
	if err != nil || state.NodeID != "n1" || len(state.Profiles) != 0 || state.Version != currentStateVersion {
		t.Fatalf("состояние %+v, %v", state, err)
	}
	q, err := NewPendingQueue(pendingPath, nil)
	if err != nil || len(q.items) != 0 {
		t.Fatalf("очередь: %v", err)
	}
	if err := q.Enqueue("t", "k", map[string]string{"type": "x"}); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	kept := 0
	for _, f := range files {
		if strings.Contains(f.Name(), ".damaged-") {
			kept++
		}
	}
	if kept != 2 {
		t.Fatalf("испорченных файлов сохранено %d, ожидалось 2", kept)
	}
}

// Отметка о выполненной команде не пишет файл состояния сама, но попадает в него
// со следующим сохранением.
func TestSeenCommandIsSavedWithTheState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	repo := NewStateRepository(path)
	a, err := NewAgent(Config{NodeID: "n1", ServerKey: "n1", ApplyMode: "dry-run"}, nil, nil, NewDryRunXrayController(), repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	a.markCommandSeen("c1")
	a.markCommandSeen("")
	if !a.isCommandSeen("c1") || a.isCommandSeen("c2") || a.isCommandSeen("") {
		t.Fatal("отметка о команде не работает")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("файл состояния записан ради отметки: %v", err)
	}
	if err := a.saveState(); err != nil {
		t.Fatal(err)
	}
	again, err := repo.Load("n1")
	if err != nil || again.SeenCommands["c1"].IsZero() {
		t.Fatalf("после перезапуска: %+v, %v", again, err)
	}
}
