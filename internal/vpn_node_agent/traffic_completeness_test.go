package vpn_node_agent

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// ============================================================================
// Полнота отчётов о трафике. Центр предлагает помощь тем, кто за час ни разу
// не подключился, поэтому отчёт обязан отличать «ноль» от «не знаем».
// ============================================================================

// meteredXray добавляет время работы Xray и сбой чтения одного счётчика.
type meteredXray struct {
	*recordingXray
	uptime    time.Duration
	uptimeErr error
	failEmail string
}

func (x *meteredXray) Uptime(context.Context) (time.Duration, error) { return x.uptime, x.uptimeErr }

func (x *meteredXray) QueryUserTraffic(ctx context.Context, email string) (UserTraffic, error) {
	if email == x.failEmail {
		return UserTraffic{}, errors.New("stat is broken")
	}
	return x.recordingXray.QueryUserTraffic(ctx, email)
}

func TestTrafficReportCarriesXrayStart(t *testing.T) {
	agent, base, queue := newTestAgent(t, "lt-1")
	x := &meteredXray{recordingXray: base, uptime: 90 * time.Second}
	agent.xray = x
	seedUser(t, agent, 1)

	before := time.Now().UTC()
	if err := agent.publishTrafficStats(context.Background()); err != nil {
		t.Fatal(err)
	}
	ev := readQueue(t, queue)[0]
	if !ev.HysteriaAccounting || ev.XrayStartedAt == nil {
		t.Fatalf("отчёт без признаков полноты: %+v", ev)
	}
	if d := before.Sub(*ev.XrayStartedAt); d < 88*time.Second || d > 92*time.Second {
		t.Fatalf("запуск Xray %s назад, ожидалось 90 с", d)
	}
	if ev.CreatedAt.Before(before.Add(-time.Second)) || ev.CreatedAt.After(time.Now()) {
		t.Fatalf("время отчёта %s", ev.CreatedAt)
	}
}

// Время запуска не получено: отчёт уходит, но полным не считается.
func TestTrafficReportWithoutUptimeIsMarkedIncomplete(t *testing.T) {
	agent, base, queue := newTestAgent(t, "lt-1")
	agent.xray = &meteredXray{recordingXray: base, uptimeErr: errors.New("unimplemented")}
	seedUser(t, agent, 1)
	if err := agent.publishTrafficStats(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ev := readQueue(t, queue)[0]; ev.XrayStartedAt != nil {
		t.Fatalf("выдуманное время запуска: %s", ev.XrayStartedAt)
	}
}

// Один из счётчиков пользователя не прочитан: частичная сумма не отправляется.
func TestTrafficReportSkipsPartiallyReadUser(t *testing.T) {
	agent, base, queue := newTestAgent(t, "lt-1")
	x := &meteredXray{recordingXray: base, failEmail: emailCDN}
	agent.xray = x
	seedUser(t, agent, 1)
	if err := agent.publishTrafficStats(context.Background()); err != nil {
		t.Fatal(err)
	}
	x.failEmail = ""
	if err := agent.publishTrafficStats(context.Background()); err != nil {
		t.Fatal(err)
	}
	// В очереди только второй отчёт: первый был бы неполным.
	if evs := readQueue(t, queue); len(evs) != 1 || len(evs[0].Items) != 2 {
		t.Fatalf("отчёты: %+v", evs)
	}
}

// Подключение к отдельному серверу Hysteria2 попадает в отчёт и переживает
// перезапуск агента. Адрес клиента никуда не записывается.
func TestHysteriaConnectionIsReportedAndPersisted(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.json")
	queue, err := NewPendingQueue(filepath.Join(dir, "pending.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	newAgent := func() *Agent {
		a, err := NewAgent(Config{NodeID: "us-1", ServerKey: "us-1", ApplyMode: "api"}, nil, nil,
			newRecordingXray(), NewStateRepository(statePath), queue)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	agent := newAgent()
	seedUser(t, agent, 1)
	if err := agent.publishTrafficStats(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ev := readQueue(t, queue)[0]; ev.Items[0].LastConnectAt != nil {
		t.Fatal("подключение отмечено до подключения")
	}

	rec := httptest.NewRecorder()
	agent.HysteriaAuthHandler()(rec, httptest.NewRequest(http.MethodPost, "/hysteria/auth",
		strings.NewReader(`{"addr":"203.0.113.42:5000","auth":"uuid-1","tx":1}`)))
	if !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("аутентификация: %s", rec.Body.String())
	}
	// Отказ подключением не считается.
	rec = httptest.NewRecorder()
	agent.HysteriaAuthHandler()(rec, httptest.NewRequest(http.MethodPost, "/hysteria/auth",
		strings.NewReader(`{"addr":"203.0.113.42:5000","auth":"other","tx":1}`)))
	if n := len(agent.state.HysteriaConnects); n != 1 {
		t.Fatalf("подключений %d", n)
	}

	restarted := newAgent()
	if err := restarted.publishTrafficStats(context.Background()); err != nil {
		t.Fatal(err)
	}
	evs := readQueue(t, queue)
	for _, it := range evs[len(evs)-1].Items {
		if it.TelegramID != userID || it.LastConnectAt == nil || time.Since(*it.LastConnectAt) > time.Minute {
			t.Fatalf("после перезапуска: %+v", it)
		}
	}

	// Учётки больше нет — отметка тоже не хранится.
	for k, p := range restarted.state.Profiles {
		p.Enabled = false
		restarted.state.Profiles[k] = p
	}
	restarted.forgetTrafficCounters()
	if len(restarted.state.HysteriaConnects) != 0 {
		t.Fatal("отметка о подключении осталась после отзыва доступа")
	}
}
