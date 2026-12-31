package vpn_node_agent

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"

	proxyman "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	hysteriaaccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/proxy/vless"
	"google.golang.org/grpc"
)

const testUUID = "6f0e2c1a-6d0a-4a57-9f0b-1c7f7d5a0001"

// fakeXray отвечает на HandlerService так же, как Xray 26: об отсутствующей
// учётке — одной пустой записью, о неизвестном инбаунде — ошибкой.
type fakeXray struct {
	proxyman.UnimplementedHandlerServiceServer
	mu    sync.Mutex
	users map[string]*protocol.User // инбаунд|email
	calls []string
	blind bool // версия, которая не умеет показывать учётки
}

func (f *fakeXray) GetInboundUsers(ctx context.Context, r *proxyman.GetInboundUserRequest) (*proxyman.GetInboundUserResponse, error) {
	if f.blind {
		return f.UnimplementedHandlerServiceServer.GetInboundUsers(ctx, r)
	}
	if r.GetTag() == "missing" {
		return nil, errors.New("app/proxyman/inbound: handler not found: missing")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if u := f.users[r.GetTag()+"|"+r.GetEmail()]; u != nil {
		return &proxyman.GetInboundUserResponse{Users: []*protocol.User{u}}, nil
	}
	return &proxyman.GetInboundUserResponse{Users: []*protocol.User{{}}}, nil
}

func (f *fakeXray) AlterInbound(_ context.Context, r *proxyman.AlterInboundRequest) (*proxyman.AlterInboundResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	op, err := r.GetOperation().GetInstance()
	if err != nil {
		return nil, err
	}
	switch op := op.(type) {
	case *proxyman.AddUserOperation:
		key := r.GetTag() + "|" + op.GetUser().GetEmail()
		if f.users[key] != nil {
			return nil, errors.New("proxy/vless: User " + op.GetUser().GetEmail() + " already exists.")
		}
		f.users[key] = op.GetUser()
		f.calls = append(f.calls, "add "+key)
	case *proxyman.RemoveUserOperation:
		key := r.GetTag() + "|" + op.GetEmail()
		if f.users[key] == nil {
			return nil, errors.New("proxy/vless: User " + op.GetEmail() + " not found.")
		}
		delete(f.users, key)
		f.calls = append(f.calls, "remove "+key)
	}
	return &proxyman.AlterInboundResponse{}, nil
}

func startFakeXray(t *testing.T) (*fakeXray, *APIXrayController) {
	t.Helper()
	f := &fakeXray{users: map[string]*protocol.User{}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	proxyman.RegisterHandlerServiceServer(srv, f)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	c, err := NewAPIXrayController(t.Context(), l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return f, c
}

// Повторная выдача того же ключа не должна трогать учётку: вместе с ней Xray
// обрывает соединения человека.
func TestSameKeyLeavesXrayUserAlone(t *testing.T) {
	f, c := startFakeXray(t)
	ctx := t.Context()
	vlessKey := func(uuid, flow string, level uint32) func() error {
		return func() error { return c.EnsureVLESSUser(ctx, "in", "tg-1", uuid, flow, level) }
	}
	hysteriaKey := func(auth string) func() error {
		return func() error { return c.EnsureHysteriaUser(ctx, "hy", "tg-1", auth, 0) }
	}
	const other = "6f0e2c1a-6d0a-4a57-9f0b-1c7f7d5a0002"
	for _, step := range []struct {
		name string
		do   func() error
		want []string
	}{
		{"новая учётка", vlessKey(testUUID, "xtls-rprx-vision", 0), []string{"add in|tg-1"}},
		{"тот же ключ", vlessKey(testUUID, "xtls-rprx-vision", 0), nil},
		{"тот же ключ другими буквами", vlessKey("6F0E2C1A-6D0A-4A57-9F0B-1C7F7D5A0001", "xtls-rprx-vision", 0), nil},
		{"другой flow", vlessKey(testUUID, "", 0), []string{"remove in|tg-1", "add in|tg-1"}},
		{"другой уровень", vlessKey(testUUID, "", 1), []string{"remove in|tg-1", "add in|tg-1"}},
		{"другой ключ", vlessKey(other, "", 1), []string{"remove in|tg-1", "add in|tg-1"}},
		{"новая учётка Hysteria2", hysteriaKey(testUUID), []string{"add hy|tg-1"}},
		{"тот же пароль Hysteria2", hysteriaKey(testUUID), nil},
		{"другой пароль Hysteria2", hysteriaKey(other), []string{"remove hy|tg-1", "add hy|tg-1"}},
	} {
		f.calls = nil
		if err := step.do(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if !slices.Equal(f.calls, step.want) {
			t.Errorf("%s: вызовы %v, ожидались %v", step.name, f.calls, step.want)
		}
	}
}

// Версия Xray, которая не показывает учётки: ключ всё равно обновляется.
func TestEnsureUserWhenXrayCannotListUsers(t *testing.T) {
	f, c := startFakeXray(t)
	f.blind = true
	for range 2 {
		if err := c.EnsureVLESSUser(t.Context(), "in", "tg-1", testUUID, "", 0); err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"add in|tg-1", "remove in|tg-1", "add in|tg-1"}; !slices.Equal(f.calls, want) {
		t.Fatalf("вызовы %v, ожидались %v", f.calls, want)
	}
}

func TestEnsureUserReportsMissingInbound(t *testing.T) {
	_, c := startFakeXray(t)
	if err := c.EnsureVLESSUser(t.Context(), "missing", "tg-1", testUUID, "", 0); !isMissingInboundError(err) {
		t.Fatalf("ошибка %v, ожидалось «инбаунда нет»", err)
	}
}

// Пропавшую учётку сторож обязан увидеть: Xray отвечает о ней пустой записью.
func TestInboundHasUserSeesLostUser(t *testing.T) {
	f, c := startFakeXray(t)
	f.users["in|tg-1"] = &protocol.User{Email: "tg-1", Account: serial.ToTypedMessage(&vless.Account{Id: testUUID})}
	for email, want := range map[string]bool{"tg-1": true, "tg-2": false} {
		if got, err := c.InboundHasUser(t.Context(), "in", email); err != nil || got != want {
			t.Errorf("%s: %v, %v; ожидалось %v", email, got, err, want)
		}
	}
	if sameAccount(nil, &hysteriaaccount.Account{Auth: "a"}) || sameAccount(serial.ToTypedMessage(&vless.Account{Id: testUUID}), &hysteriaaccount.Account{Auth: testUUID}) {
		t.Error("учётки разных протоколов не должны совпадать")
	}
}
