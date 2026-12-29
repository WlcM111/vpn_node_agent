package vpn_node_agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sort"
	"sync"
	"time"

	commonkafka "vpn_node_agent/internal/common/kafka"
	kafkacontracts "vpn_node_agent/internal/contracts/kafka"

	kafkago "github.com/segmentio/kafka-go"
)

type Agent struct {
	cfg      Config
	reader   *kafkago.Reader
	producer *commonkafka.Producer
	xray     XrayController
	repo     *StateRepository
	pending  *PendingQueue

	// load — показатели нагрузки ноды: активные подключения и скорость
	// трафика. Заполняется между heartbeat-ами, читается при их отправке.
	load *loadStats

	mu    sync.Mutex
	state *AgentState
}

func NewAgent(cfg Config, reader *kafkago.Reader, producer *commonkafka.Producer, xray XrayController, repo *StateRepository, pending *PendingQueue) (*Agent, error) {
	state, err := repo.Load(cfg.NodeID)
	if err != nil {
		return nil, err
	}
	// Показатели нагрузки: активные подключения и скорость трафика ноды.
	loadTracker := newLoadStats(inboundTagsFromEnv(os.Getenv("NODE_AGENT_INBOUND_TAGS")))

	return &Agent{cfg: cfg, reader: reader, producer: producer, xray: xray, repo: repo,
		pending: pending, state: state, load: loadTracker}, nil
}

func (a *Agent) Run(ctx context.Context) error {
	slog.Info("vpn-node-agent started", "node_id", a.cfg.NodeID, "server_key", a.cfg.ServerKey, "apply_mode", a.cfg.ApplyMode)

	if err := a.reconcileState(ctx); err != nil {
		slog.Warn("vpn-node-agent reconcile state error (continuing anyway)", "err", err)
	}
	a.cleanupSeenCommands()
	a.pruneDisabledProfiles()
	a.forgetTrafficCounters()

	heartbeatInterval := a.cfg.HeartbeatInterval
	if heartbeatInterval <= 0 {
		heartbeatInterval = 30 * time.Second
	}
	heartbeatTicker := time.NewTicker(heartbeatInterval)
	defer heartbeatTicker.Stop()

	cleanupTicker := time.NewTicker(5 * time.Minute)
	defer cleanupTicker.Stop()

	trafficInterval := a.cfg.TrafficInterval
	if trafficInterval <= 0 {
		trafficInterval = 60 * time.Second
	}
	trafficTicker := time.NewTicker(trafficInterval)
	defer trafficTicker.Stop()

	watchdogInterval := a.cfg.WatchdogInterval
	if watchdogInterval <= 0 {
		watchdogInterval = 10 * time.Second
	}
	watchdogTicker := time.NewTicker(watchdogInterval)
	defer watchdogTicker.Stop()

	if a.pending != nil {
		go a.pending.RunPublisher(ctx)
	}

	go func() {
		// Перезапуск-обёртка: если consumeCommands по любой причине завершился
		// (не из-за отмены контекста) — ждём и запускаем заново. Это последняя
		// линия обороны против «мёртвого навсегда» консьюмера после обрыва Kafka.
		for {
			if ctx.Err() != nil {
				return
			}
			err := a.consumeCommands(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				slog.Error("vpn-node-agent command consumer exited, restarting", "err", err)
			} else {
				slog.Warn("vpn-node-agent command consumer returned nil unexpectedly, restarting")
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
	}()

	if err := a.publishHeartbeat(ctx); err != nil {
		slog.Warn("vpn-node-agent initial heartbeat enqueue failed", "err", err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeatTicker.C:
			if err := a.publishHeartbeat(ctx); err != nil {
				slog.Warn("vpn-node-agent heartbeat enqueue failed", "err", err)
			}
		case <-cleanupTicker.C:
			a.cleanupSeenCommands()
			a.pruneDisabledProfiles()
			a.forgetTrafficCounters()
		case <-watchdogTicker.C:
			a.checkInboundWatchdog(ctx)
		case <-trafficTicker.C:
			if err := a.publishTrafficStats(ctx); err != nil {
				slog.Warn("vpn-node-agent traffic stats enqueue failed", "err", err)
			}
		}
	}
}

func (a *Agent) Stop() error {
	if a.reader != nil {
		_ = a.reader.Close()
	}
	if a.producer != nil {
		_ = a.producer.Close()
	}
	if a.xray != nil {
		_ = a.xray.Close()
	}
	return nil
}

// markCommandSeen возвращает true, если команда видна впервые (нужно обработать).
// Если команда уже была обработана (есть в seen, TTL не истёк) — возвращает false.
func (a *Agent) markCommandSeen(commandID string) (bool, error) {
	if commandID == "" {
		return true, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.SeenCommands == nil {
		a.state.SeenCommands = map[string]time.Time{}
	}
	if _, ok := a.state.SeenCommands[commandID]; ok {
		return false, nil
	}
	a.state.SeenCommands[commandID] = time.Now().UTC()
	return true, a.repo.Save(a.state)
}

// isCommandSeen возвращает true, если commandID уже зарегистрирован как успешно
// обработанный. В отличие от markCommandSeen, эта функция НЕ модифицирует state —
// просто читает. Используется консьюмером, чтобы дешёво отсеять дубликаты до
// фактической обработки, не блокируя retry при временных сбоях.
func (a *Agent) isCommandSeen(commandID string) bool {
	if commandID == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.SeenCommands == nil {
		return false
	}
	_, ok := a.state.SeenCommands[commandID]
	return ok
}

// saveState сохраняет состояние агента на диск под общим локом.
func (a *Agent) saveState() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.repo.Save(a.state)
}

// accumulateTraffic превращает показание Xray (кумулятив с момента ЕГО старта)
// в монотонно неубывающий счётчик узла и возвращает итоговые значения.
//
// Падение показания относительно предыдущего означает рестарт Xray: прошлое
// значение переносится в базу, и счёт продолжается с нуля. Без этого центр
// получал откат счётчика, а с ним — навсегда замороженную цифру трафика.
func (a *Agent) accumulateTraffic(email string, uplink, downlink int64) (int64, int64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.state.Traffic == nil {
		a.state.Traffic = map[string]TrafficCounter{}
	}
	c := a.state.Traffic[email]
	if uplink < c.LastUplink {
		c.BaseUplink += c.LastUplink
	}
	if downlink < c.LastDownlink {
		c.BaseDownlink += c.LastDownlink
	}
	c.LastUplink = uplink
	c.LastDownlink = downlink
	c.UpdatedAt = time.Now().UTC()
	a.state.Traffic[email] = c

	return c.BaseUplink + c.LastUplink, c.BaseDownlink + c.LastDownlink
}

// forgetTrafficCounters убирает счётчики, для которых на узле больше нет ни
// одного включённого профиля: карта не должна расти бесконечно.
func (a *Agent) forgetTrafficCounters() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.state.Traffic) == 0 && len(a.state.HysteriaConnects) == 0 {
		return
	}
	alive := make(map[string]struct{}, len(a.state.Profiles))
	users := make(map[int64]struct{}, len(a.state.Profiles))
	for _, p := range a.state.Profiles {
		if p.Enabled && p.Email != "" {
			alive[p.Email] = struct{}{}
			users[p.TelegramID] = struct{}{}
		}
	}
	changed := false
	for id := range a.state.HysteriaConnects {
		if _, ok := users[id]; !ok {
			delete(a.state.HysteriaConnects, id)
			changed = true
		}
	}
	for email := range a.state.Traffic {
		if _, ok := alive[email]; !ok {
			delete(a.state.Traffic, email)
			changed = true
		}
	}
	if changed {
		_ = a.repo.Save(a.state)
	}
}

// pruneDisabledProfiles удаляет давно отключённые профили старше TTL
// (по умолчанию 24h), чтобы state.json не разрастался до мегабайтов.
func (a *Agent) pruneDisabledProfiles() {
	retention := a.cfg.DisabledProfileRetention
	if retention <= 0 {
		retention = 24 * time.Hour
	}
	cutoff := time.Now().UTC().Add(-retention)

	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.state.Profiles) == 0 {
		return
	}
	pruned := 0
	for key, p := range a.state.Profiles {
		if p.Enabled {
			continue
		}
		ts := p.UpdatedAt
		if ts.IsZero() && p.AccessUntil != nil {
			ts = *p.AccessUntil
		}
		if ts.IsZero() || !ts.Before(cutoff) {
			continue
		}
		delete(a.state.Profiles, key)
		pruned++
	}
	if pruned > 0 {
		slog.Info("vpn-node-agent pruned stale disabled profiles", "count", pruned)
		if err := a.repo.Save(a.state); err != nil {
			slog.Warn("vpn-node-agent save after prune failed", "err", err)
		}
	}
}

// checkInboundWatchdog проверяет, что все активные профили из state.json
// реально присутствуют в памяти запущенного Xray. При рассинхроне (например,
// после внешнего рестарта xray.service) немедленно запускает reconcileState.
func (a *Agent) checkInboundWatchdog(ctx context.Context) bool {
	watcher, ok := a.xray.(inboundUsersWatcher)
	if !ok {
		return false
	}

	now := time.Now().UTC()
	expectedCount := make(map[string]int)
	sampleEmail := make(map[string]string)

	a.mu.Lock()
	for _, p := range a.state.Profiles {
		if !p.Enabled || p.InboundTag == "" || p.Email == "" {
			continue
		}
		if p.AccessUntil != nil && !p.AccessUntil.After(now) {
			continue
		}
		expectedCount[p.InboundTag]++
		if prev, exists := sampleEmail[p.InboundTag]; !exists || p.Email < prev {
			sampleEmail[p.InboundTag] = p.Email
		}
	}
	a.mu.Unlock()

	if len(expectedCount) == 0 {
		return false
	}

	tags := make([]string, 0, len(expectedCount))
	for tag := range expectedCount {
		tags = append(tags, tag)
	}
	sort.Strings(tags)

	needReconcile := false
	for _, tag := range tags {
		want := expectedCount[tag]
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		count, err := watcher.InboundUsersCount(qctx, tag)
		cancel()
		if err != nil {
			if errors.Is(err, ErrXrayUnavailable) {
				return false
			}
			if isMissingInboundError(err) {
				continue
			}
			slog.Debug("vpn-node-agent watchdog count failed", "inbound", tag, "err", err)
			continue
		}
		if count < int64(want) {
			slog.Warn("vpn-node-agent watchdog detected user loss in xray, rehydrating",
				"inbound", tag, "xray_count", count, "expected_min", want)
			needReconcile = true
			break
		}
		email := sampleEmail[tag]
		hctx, hcancel := context.WithTimeout(ctx, 5*time.Second)
		has, err := watcher.InboundHasUser(hctx, tag, email)
		hcancel()
		if err != nil {
			if errors.Is(err, ErrXrayUnavailable) {
				return false
			}
			continue
		}
		if !has {
			slog.Warn("vpn-node-agent watchdog sample user missing in xray, rehydrating",
				"inbound", tag, "email", email)
			needReconcile = true
			break
		}
	}

	if !needReconcile {
		return false
	}
	if err := a.reconcileState(ctx); err != nil {
		slog.Warn("vpn-node-agent watchdog reconcile failed", "err", err)
	}
	return true
}

func (a *Agent) cleanupSeenCommands() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.SeenCommands == nil {
		return
	}
	cutoff := time.Now().UTC().Add(-24 * time.Hour)
	changed := false
	for k, t := range a.state.SeenCommands {
		if t.Before(cutoff) {
			delete(a.state.SeenCommands, k)
			changed = true
		}
	}
	if changed {
		_ = a.repo.Save(a.state)
	}
}

func (a *Agent) handleSyncUser(ctx context.Context, cmd *kafkacontracts.NodeSyncUserCommand) error {
	if cmd == nil {
		return nil
	}
	slog.Info("vpn-node-agent sync user", "telegram_id", cmd.TelegramID, "access_rev", cmd.AccessRev, "profiles", len(cmd.Profiles), "command_id", cmd.CommandID)

	err := a.syncUser(ctx, cmd)
	event := kafkacontracts.VPNNodeUserSyncedEvent{
		Type:       kafkacontracts.VPNEventNodeUserSynced,
		CommandID:  cmd.CommandID,
		NodeID:     a.cfg.NodeID,
		ServerKey:  a.cfg.ServerKey,
		TelegramID: cmd.TelegramID,
		AccessRev:  cmd.AccessRev,
		Profiles:   len(cmd.Profiles),
		Success:    err == nil,
		CreatedAt:  time.Now().UTC(),
	}
	if err != nil {
		event.Error = err.Error()
		a.publishNodeError(ctx, cmd.CommandID, err)
	}

	if errors.Is(err, ErrXrayUnavailable) {
		return err
	}

	if pubErr := a.enqueue(a.cfg.NodeID, &event); pubErr != nil {
		slog.Error("vpn-node-agent enqueue sync result failed", "err", pubErr)
		if err == nil {
			return pubErr
		}
	}
	return err
}

func (a *Agent) syncUser(ctx context.Context, cmd *kafkacontracts.NodeSyncUserCommand) error {
	if cmd.NodeID != a.cfg.NodeID {
		return nil
	}
	if cmd.TelegramID == 0 {
		return fmt.Errorf("empty telegram_id")
	}
	if len(cmd.Profiles) == 0 {
		return fmt.Errorf("empty profiles")
	}

	for _, p := range cmd.Profiles {
		if p.InboundTag == "" {
			return fmt.Errorf("empty inbound tag for item_key=%s", p.ItemKey)
		}
		if p.Email == "" {
			return fmt.Errorf("empty email for item_key=%s", p.ItemKey)
		}
		if p.VLESSUUID == "" {
			return fmt.Errorf("empty vless uuid for item_key=%s", p.ItemKey)
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	for _, p := range cmd.Profiles {
		if existing, ok := a.state.Profiles[profileKey(p.InboundTag, p.Email)]; ok {
			if existing.AccessRev > cmd.AccessRev {
				return nil
			}
		}
	}

	for _, p := range cmd.Profiles {
		if err := a.ensureUser(ctx, p.Protocol, p.InboundTag, p.Email, p.VLESSUUID, p.Flow, p.Level); err != nil {
			// Протокол, которого этот агент не знает: опциональный профиль
			// пропускается (как профиль инбаунда, которого нет), обязательный
			// валит команду.
			if errors.Is(err, errUnsupportedProtocol) && p.Optional {
				slog.Warn("vpn-node-agent profile skipped (unsupported protocol)",
					"inbound", p.InboundTag, "email", p.Email, "protocol", p.Protocol)
				continue
			}
			// Инбаунда профиля на узле нет — это не ошибка команды: профиль
			// пропускается, остальные профили применяются штатно. Опциональный
			// профиль (CDN, XHTTP) этому узлу просто не положен. Обычный профиль
			// остаётся в командах, выпущенных до того, как инбаунд убрали с узла
			// (WS и gRPC при переходе на Reality, XHTTP и Hysteria2): повтор
			// такую команду не исправит, а задержал бы очередь узла — до 20
			// попыток на каждую команду из накопившегося хвоста.
			if isMissingInboundError(err) {
				slog.Warn("vpn-node-agent profile skipped (inbound missing)",
					"inbound", p.InboundTag, "email", p.Email, "optional", p.Optional)
				continue
			}
			return err
		}
		a.state.Profiles[profileKey(p.InboundTag, p.Email)] = AppliedProfile{
			TelegramID:  cmd.TelegramID,
			AccessRev:   cmd.AccessRev,
			ItemKey:     p.ItemKey,
			InboundTag:  p.InboundTag,
			Email:       p.Email,
			VLESSUUID:   p.VLESSUUID,
			Flow:        p.Flow,
			Level:       p.Level,
			AccessUntil: p.AccessUntil,
			Enabled:     true,
			UpdatedAt:   time.Now().UTC(),
			Protocol:    p.Protocol,
		}
	}
	return a.repo.Save(a.state)
}

// errUnsupportedProtocol — профиль с протоколом инбаунда, который агент не
// умеет регистрировать.
var errUnsupportedProtocol = errors.New("unsupported inbound protocol")

// ensureUser регистрирует учётку в инбаунде по протоколу профиля: VLESS (по
// умолчанию) или Hysteria2 внутри Xray — паролем служит VLESS-UUID.
func (a *Agent) ensureUser(ctx context.Context, protocol, inboundTag, email, vlessUUID, flow string, level uint32) error {
	switch protocol {
	case kafkacontracts.ProfileProtocolVLESS:
		return a.xray.EnsureVLESSUser(ctx, inboundTag, email, vlessUUID, flow, level)
	case kafkacontracts.ProfileProtocolHysteria:
		return a.xray.EnsureHysteriaUser(ctx, inboundTag, email, vlessUUID, level)
	default:
		return fmt.Errorf("%w %q for inbound %s", errUnsupportedProtocol, protocol, inboundTag)
	}
}

func (a *Agent) handleRevokeUser(ctx context.Context, cmd *kafkacontracts.NodeRevokeUserCommand) error {
	if cmd == nil {
		return nil
	}
	slog.Info("vpn-node-agent revoke user", "telegram_id", cmd.TelegramID, "access_rev", cmd.AccessRev, "profiles", len(cmd.Profiles), "reason", cmd.Reason, "command_id", cmd.CommandID)

	revoked, err := a.revokeUser(ctx, cmd)
	event := kafkacontracts.VPNNodeUserRevokedEvent{
		Type:       kafkacontracts.VPNEventNodeUserRevoked,
		CommandID:  cmd.CommandID,
		NodeID:     a.cfg.NodeID,
		ServerKey:  a.cfg.ServerKey,
		TelegramID: cmd.TelegramID,
		AccessRev:  cmd.AccessRev,
		Profiles:   revoked,
		Success:    err == nil,
		CreatedAt:  time.Now().UTC(),
	}
	if err != nil {
		event.Error = err.Error()
		a.publishNodeError(ctx, cmd.CommandID, err)
	}

	if errors.Is(err, ErrXrayUnavailable) {
		return err
	}

	if pubErr := a.enqueue(a.cfg.NodeID, &event); pubErr != nil {
		slog.Error("vpn-node-agent enqueue revoke result failed", "err", pubErr)
		if err == nil {
			return pubErr
		}
	}
	return err
}

func (a *Agent) revokeUser(ctx context.Context, cmd *kafkacontracts.NodeRevokeUserCommand) (int, error) {
	if cmd.NodeID != a.cfg.NodeID {
		return 0, nil
	}
	if cmd.TelegramID == 0 {
		return 0, fmt.Errorf("empty telegram_id")
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	// Anti-rollback: не откатываем состояние более старой командой. Проверка
	// применяется только к тем профилям, которых команда реально касается —
	// иначе свежий sync основного профиля навсегда заблокировал бы отзыв
	// CDN-учётки по квоте.
	for key, existing := range a.state.Profiles {
		if existing.TelegramID != cmd.TelegramID {
			continue
		}
		if cmd.Scope == kafkacontracts.RevokeScopeListedProfiles {
			affected := false
			for _, p := range cmd.Profiles {
				if profileKey(p.InboundTag, p.Email) == key {
					affected = true
					break
				}
			}
			if !affected {
				continue
			}
		}
		if existing.AccessRev > cmd.AccessRev {
			return 0, nil
		}
	}

	// Отзыв по умолчанию тотальный: пользователь теряет доступ к узлу целиком,
	// а не только к тем inbound'ам, что попали в команду. Список профилей в
	// команде строится по ТЕКУЩЕЙ конфигурации эндпоинтов, и если эндпоинт
	// отвязали от узла (CDN переехал на другую ноду), профиль в команду не
	// попадёт — а регистрация в inbound на узле останется, и отозванный
	// пользователь продолжит через него ходить.
	//
	// Поэтому объединяем присланный список со ВСЕМИ профилями пользователя,
	// которые узел знает про себя, и дедуплицируем по (inbound_tag, email).
	//
	// Исключение — Scope=listed_profiles: частичное отключение (исчерпана
	// CDN-квота). Тогда снимаем РОВНО перечисленные профили, иначе снятие
	// CDN-учётки унесло бы с собой основной доступ пользователя.
	listedOnly := cmd.Scope == kafkacontracts.RevokeScopeListedProfiles
	if listedOnly && len(cmd.Profiles) == 0 {
		return 0, fmt.Errorf("listed_profiles scope with empty profiles")
	}
	targets := make([]kafkacontracts.VPNNodeUserProfile, 0, len(cmd.Profiles)+4)
	seenTargets := make(map[string]struct{}, len(cmd.Profiles)+4)
	addTarget := func(p kafkacontracts.VPNNodeUserProfile) {
		if p.InboundTag == "" || p.Email == "" {
			return
		}
		key := profileKey(p.InboundTag, p.Email)
		if _, dup := seenTargets[key]; dup {
			return
		}
		seenTargets[key] = struct{}{}
		targets = append(targets, p)
	}
	for _, p := range cmd.Profiles {
		addTarget(p)
	}
	if !listedOnly {
		for _, existing := range a.state.Profiles {
			if existing.TelegramID != cmd.TelegramID {
				continue
			}
			addTarget(kafkacontracts.VPNNodeUserProfile{
				ItemKey:    existing.ItemKey,
				InboundTag: existing.InboundTag,
				Email:      existing.Email,
				VLESSUUID:  existing.VLESSUUID,
			})
		}
	}

	revoked := 0
	for _, p := range targets {
		if p.InboundTag == "" || p.Email == "" {
			continue
		}
		if err := a.xray.RemoveVLESSUser(ctx, p.InboundTag, p.Email); err != nil && !isIgnorableRemoveError(err) {
			return revoked, err
		}
		key := profileKey(p.InboundTag, p.Email)
		if existing, ok := a.state.Profiles[key]; ok {
			existing.Enabled = false
			existing.AccessRev = cmd.AccessRev
			existing.UpdatedAt = time.Now().UTC()
			a.state.Profiles[key] = existing
		}
		revoked++
	}
	if err := a.repo.Save(a.state); err != nil {
		return revoked, err
	}
	return revoked, nil
}

func (a *Agent) publishHeartbeat(ctx context.Context) error {
	a.mu.Lock()
	count := a.repo.CountEnabled(a.state)
	a.mu.Unlock()

	// Скорость трафика снимаем прямо здесь: heartbeat идёт чаще, чем сбор
	// пользовательского трафика, и нагрузка на канал должна обновляться
	// с той же частотой.
	a.collectNodeTraffic(ctx)

	onlineUsers, upBps, downBps := int(0), int64(0), int64(0)
	if a.load != nil {
		onlineUsers, upBps, downBps = a.load.snapshot()
	}

	event := kafkacontracts.VPNNodeHeartbeatEvent{
		Type:         kafkacontracts.VPNEventNodeHeartbeat,
		NodeID:       a.cfg.NodeID,
		ServerKey:    a.cfg.ServerKey,
		Online:       true,
		AppliedUsers: count,
		OnlineUsers:  onlineUsers,
		UplinkBps:    upBps,
		DownlinkBps:  downBps,
		XrayAPIAddr:  a.cfg.XrayAPIAddr,
		AgentVersion: a.cfg.AgentVersion,
		CreatedAt:    time.Now().UTC(),
	}
	return a.enqueue(a.cfg.NodeID, &event)
}

// publishTrafficStats собирает кумулятивный трафик по всем включённым профилям
// узла (через Xray Stats API) и публикует пачкой в vpn.events.
//
// Единица измерения — УЧЁТКА (email), потому что Xray ведёт счётчик
// user>>><email>>>>traffic>>>*, то есть по учётке, а не по инбаунду. Раньше
// профили одного пользователя (основной + CDN) делили один email, и трафик
// разных транспортов был физически неразделим. Теперь оркестратор выдаёт
// CDN-профилю собственный email, поэтому дедуп идёт по email и вместе с
// каждым значением уходит его inbound_tag — центр по нему и классифицирует
// трафик, не догадываясь по имени.
//
// Если один и тот же email встретился в двух инбаундах (Reality- и
// XHTTP-профиль делят учётку), inbound_tag не отправляем: неоднозначный трафик
// центр обязан оставить неклассифицированным, а не записать в CDN-квоту.
//
// По этим же отчётам центр решает, что человек ни разу не подключился, поэтому
// неполные данные не отправляются: если не прочитан хотя бы один счётчик
// пользователя, он пропускает отчёт целиком и дождётся следующего.
func (a *Agent) publishTrafficStats(ctx context.Context) error {
	// Отчёт описывает момент до чтения счётчиков, а не после.
	takenAt := time.Now().UTC()

	// снимок нужных учёток под локом, запросы к Xray — вне лока
	a.mu.Lock()
	type ue struct {
		telegramID int64
		email      string
		inboundTag string
	}
	byEmail := make(map[string]*ue, len(a.state.Profiles))
	order := make([]string, 0, len(a.state.Profiles))
	for _, p := range a.state.Profiles {
		if !p.Enabled || p.Email == "" {
			continue
		}
		if prev, ok := byEmail[p.Email]; ok {
			// email встретился в другом инбаунде — классификация неоднозначна
			if prev.inboundTag != p.InboundTag {
				prev.inboundTag = ""
			}
			continue
		}
		byEmail[p.Email] = &ue{telegramID: p.TelegramID, email: p.Email, inboundTag: p.InboundTag}
		order = append(order, p.Email)
	}
	targets := make([]ue, 0, len(order))
	for _, email := range order {
		targets = append(targets, *byEmail[email])
	}
	connects := maps.Clone(a.state.HysteriaConnects)
	a.mu.Unlock()

	if len(targets) == 0 {
		return nil
	}

	items := make([]kafkacontracts.VPNNodeTrafficItem, 0, len(targets))
	incomplete := map[int64]bool{}
	for _, t := range targets {
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		tr, err := a.xray.QueryUserTraffic(qctx, t.email)
		cancel()
		if err != nil {
			if errors.Is(err, ErrXrayUnavailable) {
				// Xray временно недоступен — прекращаем проход, попробуем в следующий тик
				return err
			}
			slog.Warn("vpn-node-agent query traffic failed", "email", t.email, "err", err)
			incomplete[t.telegramID] = true
			continue
		}
		// В центр уходит НЕ сырое показание Xray, а накопленное узлом значение:
		// оно переживает рестарт Xray и потому монотонно. Нулевой трафик тоже
		// шлём — оркестратор увидит, что пользователь активен.
		totalUp, totalDown := a.accumulateTraffic(t.email, tr.Uplink, tr.Downlink)
		item := kafkacontracts.VPNNodeTrafficItem{
			TelegramID: t.telegramID,
			Email:      t.email,
			Uplink:     totalUp,
			Downlink:   totalDown,
			InboundTag: t.inboundTag,
		}
		if at, ok := connects[t.telegramID]; ok {
			item.LastConnectAt = &at
		}
		items = append(items, item)
	}

	// Счётчики изменились — фиксируем их на диске, иначе рестарт агента
	// потерял бы базу и накопленное начало бы считаться заново.
	if err := a.saveState(); err != nil {
		slog.Warn("vpn-node-agent save traffic counters failed", "err", err)
	}

	// Срез суммарных счётчиков: пользователь, у которого сумма выросла с
	// прошлого прохода, реально передавал данные — это и есть подключение.
	if a.load != nil {
		totals := make(map[string]int64, len(items))
		for _, it := range items {
			totals[it.Email] = it.Uplink + it.Downlink
		}
		a.load.observeUsers(totals)
	}

	items = slices.DeleteFunc(items, func(it kafkacontracts.VPNNodeTrafficItem) bool { return incomplete[it.TelegramID] })
	if len(items) == 0 {
		return nil
	}

	event := kafkacontracts.VPNNodeTrafficEvent{
		Type:      kafkacontracts.VPNEventNodeTraffic,
		NodeID:    a.cfg.NodeID,
		ServerKey: a.cfg.ServerKey,
		Items:     items,
		CreatedAt: takenAt,
		// Время запуска читается после счётчиков: перезапуск Xray посреди
		// обхода тоже должен быть виден.
		XrayStartedAt:      a.xrayStartedAt(ctx),
		HysteriaAccounting: true,
	}
	return a.enqueue(a.cfg.NodeID, &event)
}

// xrayStartedAt — когда запущен Xray. nil — неизвестно, и центр не считает
// показания полными.
func (a *Agent) xrayStartedAt(ctx context.Context) *time.Time {
	reporter, ok := a.xray.(uptimeReporter)
	if !ok {
		return nil
	}
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	uptime, err := reporter.Uptime(qctx)
	if err != nil {
		slog.Warn("vpn-node-agent query xray uptime failed", "err", err)
		return nil
	}
	at := time.Now().UTC().Add(-uptime)
	return &at
}

func (a *Agent) reconcileState(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	for _, p := range a.state.Profiles {
		if !p.Enabled {
			continue
		}
		if p.AccessUntil != nil && !p.AccessUntil.After(time.Now().UTC()) {
			_ = a.xray.RemoveVLESSUser(ctx, p.InboundTag, p.Email)
			p.Enabled = false
			p.UpdatedAt = time.Now().UTC()
			a.state.Profiles[profileKey(p.InboundTag, p.Email)] = p
			continue
		}
		if err := a.ensureUser(ctx, p.Protocol, p.InboundTag, p.Email, p.VLESSUUID, p.Flow, p.Level); err != nil {
			if errors.Is(err, ErrXrayUnavailable) {
				slog.Warn("vpn-node-agent reconcile skipped due to xray unavailable", "inbound", p.InboundTag, "email", p.Email)
				continue
			}
			// Инбаунда больше нет на узле (например, убраны WS и gRPC): профиль
			// выключается, а восстановление остальных пользователей после
			// рестарта не обрывается. Выключенный профиль не участвует ни в
			// аутентификации Hysteria, ни в сборе трафика, ни в счётчике
			// heartbeat. Если инбаунд вернётся, центр снова включит профиль
			// ближайшей командой синхронизации (reconcile — каждые 10 минут).
			if isMissingInboundError(err) || errors.Is(err, errUnsupportedProtocol) {
				slog.Warn("vpn-node-agent reconcile disabled profile: inbound missing on node or protocol unsupported", "inbound", p.InboundTag, "email", p.Email, "protocol", p.Protocol)
				p.Enabled = false
				p.UpdatedAt = time.Now().UTC()
				a.state.Profiles[profileKey(p.InboundTag, p.Email)] = p
				continue
			}
			return err
		}
	}
	return a.repo.Save(a.state)
}

func (a *Agent) enqueue(key string, payload any) error {
	if a.pending == nil {
		return nil
	}
	return a.pending.Enqueue(commonkafka.TopicVPNEvents, key, payload)
}

func (a *Agent) publishNodeError(_ context.Context, commandID string, err error) {
	if err == nil {
		return
	}
	event := kafkacontracts.VPNNodeErrorEvent{
		Type:      kafkacontracts.VPNEventNodeError,
		CommandID: commandID,
		NodeID:    a.cfg.NodeID,
		ServerKey: a.cfg.ServerKey,
		Error:     err.Error(),
		CreatedAt: time.Now().UTC(),
	}
	if enqErr := a.enqueue(a.cfg.NodeID, &event); enqErr != nil {
		slog.Error("vpn-node-agent enqueue node error failed", "err", enqErr)
	}
}
