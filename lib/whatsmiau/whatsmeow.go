package whatsmiau

import (
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/lib/proxypool"
	"github.com/verbeux-ai/whatsmiau/lib/storage/gcs"
	"github.com/verbeux-ai/whatsmiau/lib/storage/s3"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"github.com/verbeux-ai/whatsmiau/services"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"go.uber.org/zap"
	"golang.org/x/net/context"
	"google.golang.org/protobuf/proto"
)

type Whatsmiau struct {
	clients            *xsync.Map[string, *whatsmeow.Client]
	callClients        *xsync.Map[string, *meowcaller.Client]
	callBridges        *xsync.Map[string, *callBridge]
	container          *sqlstore.Container
	logger             waLog.Logger
	repo               interfaces.InstanceRepository
	qrCache            *xsync.Map[string, string]
	pairingCache       *xsync.Map[string, string]
	observerRunning    *xsync.Map[string, *whatsmeow.Client]
	observerCancel     *xsync.Map[string, context.CancelFunc]
	instanceCache      *xsync.Map[string, models.Instance]
	lockConnection     *xsync.Map[string, *sync.Mutex]
	connectPhoneNumber *xsync.Map[string, string]
	emitter            chan emitter
	httpClient         *http.Client
	streamClient       *http.Client
	linkPreviewClient  *http.Client
	fileStorage        interfaces.Storage
	handlerSemaphore   chan struct{}
	contactPicSlots    chan struct{} // history contact batches fetching photos at once
	historyEmitter     chan emitter  // history chunks, apart from live events
	pendingSyncs       *xsync.Map[string, *pendingSyncWaiter]
	syncLocks          *xsync.Map[string, *sync.Mutex]
	scheduled          *scheduledMessages
}

var instance *Whatsmiau
var mu = &sync.Mutex{}

const loadMiauConnectConcurrency = 10

func runLoadMiauTasks[T any](items []T, task func(T)) {
	semaphore := make(chan struct{}, loadMiauConnectConcurrency)
	var wg sync.WaitGroup

	for _, item := range items {
		semaphore <- struct{}{}
		wg.Add(1)
		go func(item T) {
			defer wg.Done()
			defer func() { <-semaphore }()
			task(item)
		}(item)
	}

	wg.Wait()
}

func Get() *Whatsmiau {
	mu.Lock()
	defer mu.Unlock()
	return instance
}

func (s *Whatsmiau) storeClient(id string, client *whatsmeow.Client) {
	s.registerCallClient(id, client)
	s.clients.Store(id, client)
}

func (s *Whatsmiau) deleteClient(id string) {
	s.removeCallClient(id)
	s.clients.Delete(id)
}

func LoadMiau(ctx context.Context, container *sqlstore.Container) {
	mu.Lock()
	defer mu.Unlock()
	deviceStore, err := container.GetAllDevices(ctx)
	if err != nil {
		panic(err)
	}

	level := "INFO"
	if env.Env.DebugWhatsmeow {
		level = "DEBUG"
	}

	repo := instances.NewRedis(services.Redis())
	instanceList, err := repo.List(ctx, "")
	if err != nil {
		zap.L().Fatal("failed to list instances", zap.Error(err))
	}

	instanceByRemoteJid := make(map[string]models.Instance)
	for _, inst := range instanceList {
		if len(inst.RemoteJID) <= 0 {
			continue
		}

		instanceByRemoteJid[inst.RemoteJID] = inst
	}

	clients := xsync.NewMap[string, *whatsmeow.Client]()
	callClients := xsync.NewMap[string, *meowcaller.Client]()
	callBridges := xsync.NewMap[string, *callBridge]()

	clientLog := waLog.Stdout("Client", level, false)
	clientsToConnect := make([]*whatsmeow.Client, 0, len(deviceStore))
	instanceIDByClient := make(map[*whatsmeow.Client]string, len(deviceStore))
	for _, device := range deviceStore {
		client := whatsmeow.NewClient(device, clientLog)
		configureRecovery(client)
		if client.Store.ID == nil {
			zap.L().Error("device without id on db", zap.Any("device", device))
			continue
		}

		instanceFound, ok := instanceByRemoteJid[client.Store.ID.String()]
		if ok {
			clients.Store(instanceFound.ID, client)
			if err := configProxy(client, instanceFound.ID, instanceFound.InstanceProxy); err != nil {
				zap.L().Error("skipping connect: no proxy available",
					zap.Error(err), zap.String("instance", instanceFound.ID))
				continue
			}
			if env.Env.CallsEnabled {
				callClients.Store(instanceFound.ID, meowcaller.NewClient(client))
			}
			instanceIDByClient[client] = instanceFound.ID
			clientsToConnect = append(clientsToConnect, client)
			continue
		}

		if err := client.Logout(context.TODO()); err != nil {
			jid := ""
			if client.Store != nil && client.Store.ID != nil {
				jid = client.Store.ID.String()
			}
			zap.L().Error("failed to logout", zap.Error(err), zap.String("jid", jid))
		}
		if client.Store != nil && client.Store.ID != nil {
			if err := container.DeleteDevice(context.Background(), client.Store); err != nil {
				zap.L().Error("failed to delete device", zap.Error(err))
			}
		}
	}

	var storage interfaces.Storage
	switch {
	case env.Env.S3Enabled:
		storage, err = s3.New()
		if err != nil {
			zap.L().Panic("failed to create S3 storage", zap.Error(err))
		}
		zap.L().Info("media storage enabled",
			zap.String("backend", "s3"),
			zap.String("bucket", env.Env.S3Bucket),
			zap.String("prefix", env.Env.S3Prefix))
	case env.Env.GCSEnabled:
		storage, err = gcs.New(env.Env.GCSBucket)
		if err != nil {
			zap.L().Panic("failed to create GCS storage", zap.Error(err))
		}
		zap.L().Info("media storage enabled",
			zap.String("backend", "gcs"),
			zap.String("bucket", env.Env.GCSBucket))
	default:
		// Sem storage a mídia recebida só chega ao consumidor embutida como
		// base64 no webhook, ou por busca sob demanda. As duas passam o arquivo
		// inteiro pela memória; ligar um storage é o que evita isso.
		zap.L().Warn("no media storage configured, media will be delivered inline as base64")
	}

	instance = &Whatsmiau{
		clients:            clients,
		callClients:        callClients,
		callBridges:        callBridges,
		container:          container,
		logger:             clientLog,
		repo:               repo,
		qrCache:            xsync.NewMap[string, string](),
		pairingCache:       xsync.NewMap[string, string](),
		instanceCache:      xsync.NewMap[string, models.Instance](),
		observerRunning:    xsync.NewMap[string, *whatsmeow.Client](),
		observerCancel:     xsync.NewMap[string, context.CancelFunc](),
		lockConnection:     xsync.NewMap[string, *sync.Mutex](),
		connectPhoneNumber: xsync.NewMap[string, string](),
		emitter:            make(chan emitter, env.Env.EmitterBufferSize),
		httpClient: &http.Client{
			Timeout: time.Second * 30,
		},
		// Client para transferências cuja duração é proporcional ao tamanho do
		// corpo (download de mídia, entrega de webhook com mídia inline). Não
		// tem teto de tempo total porque esse teto mediria o arquivo, não a
		// saúde do servidor; quem protege contra servidor morto são os tetos por
		// etapa abaixo mais o deadline do contexto de cada chamada.
		streamClient: &http.Client{
			Transport: &http.Transport{
				Proxy:                 http.ProxyFromEnvironment,
				DialContext:           (&net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				TLSHandshakeTimeout:   15 * time.Second,
				ResponseHeaderTimeout: 60 * time.Second,
				ExpectContinueTimeout: time.Second,
				MaxIdleConns:          100,
				IdleConnTimeout:       90 * time.Second,
			},
		},
		linkPreviewClient: newLinkPreviewHTTPClient(),
		fileStorage:       storage,
		handlerSemaphore:  make(chan struct{}, env.Env.HandlerSemaphoreSize),
		contactPicSlots:   make(chan struct{}, max(env.Env.HistoryContactPicWorkers, 1)),
		historyEmitter:    make(chan emitter, max(env.Env.HistoryEmitQueue, 1)),
		pendingSyncs:      xsync.NewMap[string, *pendingSyncWaiter](),
		syncLocks:         xsync.NewMap[string, *sync.Mutex](),
		scheduled:         openScheduledMessages(services.SQLDB(), env.Env.DBDialect),
	}

	go instance.startEmitter()

	instance.startClients(clientsToConnect, func(client *whatsmeow.Client) {
		if err := client.Connect(); err != nil {
			proxypool.MarkFailed(instanceIDByClient[client], err.Error())
			jid := ""
			if client.Store != nil && client.Store.ID != nil {
				jid = client.Store.ID.String()
			}
			zap.L().Error("failed to connect connected device", zap.Error(err), zap.String("jid", jid))
		}
	})

	go instance.runScheduledMaintenance()
}

// startClients puts every handler in place and only then connects. whatsmeow
// confirms an event to WhatsApp even when nobody is listening, so whatever
// arrives before the handlers (the offline backlog comes right on connect) is
// lost.
func (s *Whatsmiau) startClients(clientsToConnect []*whatsmeow.Client, connect func(client *whatsmeow.Client)) {
	s.clients.Range(func(id string, client *whatsmeow.Client) bool {
		jid := ""
		if client.Store != nil && client.Store.ID != nil {
			jid = client.Store.ID.String()
		}
		zap.L().Info("stating event handler", zap.String("id", id), zap.String("jid", jid))
		client.AddEventHandler(s.Handle(id))
		if callClient, ok := s.callClients.Load(id); ok {
			s.attachIncomingCallHandler(id, callClient)
		}
		return true
	})

	runLoadMiauTasks(clientsToConnect, connect)
}

func (s *Whatsmiau) Connect(ctx context.Context, id string, phoneNumber string) (qrCode string, pairingCode string, err error) {
	// Tear down any in-flight QR/pair attempt when the client toggles between
	// QR-only and pairing-code mode. Once whatsmeow's QR channel is open, the
	// underlying session is "in QR mode"; calling PairPhone afterwards still
	// returns a code but WhatsApp later rejects it with "não foi possível
	// conectar". Starting fresh guarantees the session matches the method the
	// user is about to use.
	s.resetIfConnectMethodChanged(ctx, id, phoneNumber)

	client, err := s.generateClient(ctx, id)
	if err != nil {
		return "", "", err
	}
	if client == nil {
		return "", "", nil
	}

	if qr, ok := s.qrCache.Load(id); ok {
		pc, _ := s.pairingCache.Load(id)
		// A QR is already cached but the pairing code may be missing. This
		// happens when the observer was first started without a phoneNumber
		// (QR-only attempt) or when it is still mid-flight on PairPhone.
		// Request it explicitly so the caller does not race against an earlier
		// observer goroutine.
		if phoneNumber != "" && pc == "" {
			pc = s.ensurePairingCode(ctx, id, client, phoneNumber)
		}
		return qr, pc, nil
	}

	return s.observeAndQrCode(ctx, id, client, phoneNumber)
}

// resetIfConnectMethodChanged destroys an in-progress, not-yet-logged-in client
// when the caller switches between QR-only and pairing-code methods. whatsmeow's
// QR channel opens on the first connect and "locks" the session into QR mode —
// calling PairPhone later still returns a code but WhatsApp refuses the typed
// code. The only reliable way to switch methods is to discard the client and
// start over.
func (s *Whatsmiau) resetIfConnectMethodChanged(ctx context.Context, id, phoneNumber string) {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	previous, hadPrevious := s.connectPhoneNumber.Load(id)
	s.connectPhoneNumber.Store(id, phoneNumber)

	if !hadPrevious || previous == phoneNumber {
		return
	}

	client, ok := s.clients.Load(id)
	if !ok {
		return
	}
	if client.IsLoggedIn() {
		return
	}

	zap.L().Info("reset pending connection due to connect method change",
		zap.String("id", id),
		zap.Bool("previous_had_number", previous != ""),
		zap.Bool("current_has_number", phoneNumber != ""),
	)

	// A manual Disconnect emits no event, so the QR channel stays open: only
	// cancelling the context ends the observer of this attempt.
	if cancel, ok := s.observerCancel.LoadAndDelete(id); ok {
		cancel()
	}
	client.Disconnect()
	if err := s.deleteDeviceIfExists(ctx, client); err != nil {
		zap.L().Error("failed to delete device on method change", zap.String("id", id), zap.Error(err))
	}
	s.deleteClient(id)
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.observerRunning.Delete(id)
}

// ensurePairingCode returns the cached pairing code, or requests a fresh one
// from WhatsApp and stores it. Safe to call concurrently with the observer
// goroutine — the per-instance lock plus the cache double-check prevent
// duplicate PairPhone RPCs.
func (s *Whatsmiau) ensurePairingCode(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string) string {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	if pc, ok := s.pairingCache.Load(id); ok && pc != "" {
		return pc
	}

	code, err := client.PairPhone(ctx, phoneNumber, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
	if err != nil {
		zap.L().Error("failed to request pairing code (fast-path)", zap.String("id", id), zap.Error(err))
		return ""
	}
	s.pairingCache.Store(id, code)
	return code
}

// configureRecovery turns on whatsmeow's last-resort recovery for messages that
// failed to decrypt: after the normal retry receipts are exhausted, the phone is
// asked to resend the message, which comes back as an on-demand history sync.
// Without this, an undecryptable message is simply lost.
func configureRecovery(client *whatsmeow.Client) {
	client.AutomaticMessageRerequestFromPhone = true
}

var devicePropsMu sync.Mutex

func setHistorySyncPayload(client *whatsmeow.Client) {
	if client.Store == nil {
		return
	}

	customProps := proto.Clone(store.DeviceProps).(*waCompanionReg.DeviceProps)
	customProps.RequireFullSync = proto.Bool(true)
	if customProps.HistorySyncConfig == nil {
		customProps.HistorySyncConfig = &waCompanionReg.DeviceProps_HistorySyncConfig{}
	}
	customProps.HistorySyncConfig.FullSyncDaysLimit = proto.Uint32(3650)
	customProps.HistorySyncConfig.FullSyncSizeMbLimit = proto.Uint32(51200)
	customProps.HistorySyncConfig.StorageQuotaMb = proto.Uint32(51200)

	client.GetClientPayload = func() *waWa6.ClientPayload {
		devicePropsMu.Lock()
		defer devicePropsMu.Unlock()

		oldProps := store.DeviceProps
		store.DeviceProps = customProps
		payload := client.Store.GetClientPayload()
		store.DeviceProps = oldProps

		return payload
	}
}

func (s *Whatsmiau) generateClient(ctx context.Context, id string) (*whatsmeow.Client, error) {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	client, ok := s.clients.Load(id)
	if !ok {
		instanceList, err := s.repo.List(ctx, id)
		if err != nil {
			return nil, err
		}
		if len(instanceList) == 0 {
			return nil, instances.ErrorNotFound
		}

		device := s.container.NewDevice()

		client = whatsmeow.NewClient(device, s.logger)
		configureRecovery(client)

		if inst := s.getInstanceCached(id); inst.FullHistoryEnabled() {
			setHistorySyncPayload(client)
		}

		s.storeClient(id, client)
	}

	// trying recover existent connection
	if s.hasSomeDevice(client) {
		if instanceFound := s.getInstanceCached(id); instanceFound != nil {
			if err := configProxy(client, id, instanceFound.InstanceProxy); err != nil {
				return nil, err
			}
		}

		if client.IsLoggedIn() {
			return nil, nil
		}

		if err := client.Connect(); err != nil {
			if client.IsLoggedIn() {
				return nil, nil
			}
			proxypool.MarkFailed(id, err.Error())
			return nil, err
		}

		if client.IsLoggedIn() {
			return nil, nil
		}

		s.deleteClient(id)
		if err := s.deleteDeviceIfExists(ctx, client); err != nil {
			zap.L().Error("failed to hard logout", zap.Error(err))
			return nil, err
		}

		device := s.container.NewDevice()

		client = whatsmeow.NewClient(device, s.logger)
		configureRecovery(client)

		if inst := s.getInstanceCached(id); inst.FullHistoryEnabled() {
			setHistorySyncPayload(client)
		}
		s.storeClient(id, client) // replaces old client
	}

	return client, nil
}

func (s *Whatsmiau) hasSomeDevice(client *whatsmeow.Client) bool {
	noStore := client.Store == nil
	if noStore {
		return false
	}

	noDevice := client.Store.ID == nil
	if noDevice {
		return false
	}

	return true
}

func (s *Whatsmiau) observeConnection(client *whatsmeow.Client, id string, phoneNumber string) {
	existingClient, loaded := s.observerRunning.LoadOrStore(id, client)
	if loaded {
		if existingClient == client {
			zap.L().Debug("observer connection already running for this client", zap.String("id", id))
			return
		}
		zap.L().Warn("replacing stale observer connection", zap.String("id", id))
		s.observerRunning.Store(id, client)
	}

	zap.L().Debug("starting observer connection", zap.String("id", id))
	defer func() {
		zap.L().Debug("stopping observer connection", zap.String("id", id))
		if currentClient, ok := s.observerRunning.Load(id); ok && currentClient == client {
			s.observerRunning.Delete(id)
			s.observerCancel.Delete(id)
			s.qrCache.Delete(id)
			s.pairingCache.Delete(id)
		}
	}()

	ctx, cancel := context.WithTimeout(context.TODO(), time.Minute*2)
	defer cancel()
	s.observerCancel.Store(id, cancel)
	qrChan, err := client.GetQRChannel(ctx)
	if err != nil {
		zap.L().Error("failed to observe QR Code", zap.Error(err))
		return
	}

	if instanceFound := s.getInstance(id); instanceFound != nil {
		if err := configProxy(client, id, instanceFound.InstanceProxy); err != nil {
			zap.L().Error("skipping connect: no proxy available", zap.Error(err), zap.String("id", id))
			return
		}
	}
	if err := client.Connect(); err != nil {
		proxypool.MarkFailed(id, err.Error())
		zap.L().Error("failed to connect connected device", zap.Error(err))
		return
	}

	zap.L().Debug("waiting for QR channel event", zap.String("id", id))
	emittedConnecting := false
	pairingRequested := false
	for {
		select {
		case <-ctx.Done(): // QR code expiration
			zap.L().Debug("context ", zap.String("id", id), zap.Error(ctx.Err()))
			s.discardExpiredAttempt(id, client)
			return
		case evt, ok := <-qrChan:
			if !ok || evt.Event == "error" || evt.Event == "timeout" { // closed qr chan
				zap.L().Debug("QR channel closed", zap.String("id", id), zap.Any("evt", evt))
				cancel()
				continue
			}
			zap.L().Debug("received QR channel event", zap.String("id", id), zap.Any("evt", evt))
			if evt.Event == "code" {
				if !emittedConnecting {
					s.emitConnectionUpdate(id, "connecting", 0)
					emittedConnecting = true
				}
				s.qrCache.Store(id, evt.Code)

				if phoneNumber != "" && !pairingRequested {
					pairingRequested = true
					// Route through ensurePairingCode so that a concurrent
					// fast-path caller (Connect() after the QR is cached)
					// cannot trigger a second PairPhone RPC. WhatsApp
					// invalidates older codes when a new one is issued, so
					// duplicate requests lead to the frontend showing a
					// stale code that WhatsApp rejects with "could not
					// connect".
					s.ensurePairingCode(ctx, id, client, phoneNumber)
				}

				pairingCode, _ := s.pairingCache.Load(id)
				s.emitQRCodeUpdated(id, evt.Code, pairingCode)
				continue
			}

			if evt.Event == "success" || evt.Event == "logged_in" {
				if client.Store.ID == nil {
					zap.L().Error("jid is nil after login", zap.String("id", id), zap.Any("evt", evt))
					cancel()
					continue
				}

				zap.L().Info("device connected successfully", zap.String("id", id))
				client.RemoveEventHandlers()
				client.AddEventHandler(s.Handle(id))
				if _, err := s.repo.Update(context.Background(), id, &models.Instance{
					RemoteJID: client.Store.ID.String(),
				}); err != nil {
					zap.L().Error("failed to update instance after login", zap.Error(err))
				}
				s.qrCache.Delete(id)
				s.pairingCache.Delete(id)
				return
			}

			zap.L().Error("unknown event", zap.String("id", id), zap.Any("evt", evt))
		}
	}
}

// discardExpiredAttempt tears down a client whose pairing attempt ended without
// logging in. A newer attempt may own this id by now, and it can be connected
// already, so the map entry only goes away if it is still this client. The lock
// keeps generateClient from storing a new client between the check and the delete.
func (s *Whatsmiau) discardExpiredAttempt(id string, client *whatsmeow.Client) {
	if err := s.deleteDeviceIfExists(context.TODO(), client); err != nil {
		zap.L().Error("failed to hard logout", zap.String("id", id), zap.Error(err))
	}

	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	if current, ok := s.clients.Load(id); ok && current == client {
		s.deleteClient(id)
	}
}

const qrWaitTimeout = 15 * time.Second
const pairingWaitTimeout = 10 * time.Second

func waitForCachedValue(ctx context.Context, cache *xsync.Map[string, string], key string, timeout time.Duration) string {
	if value, ok := cache.Load(key); ok && value != "" {
		return value
	}

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			if value, ok := cache.Load(key); ok && value != "" {
				return value
			}
		case <-timer.C:
			value, _ := cache.Load(key)
			return value
		case <-ctx.Done():
			value, _ := cache.Load(key)
			return value
		}
	}
}

func (s *Whatsmiau) observeAndQrCode(ctx context.Context, id string, client *whatsmeow.Client, phoneNumber string) (string, string, error) {
	zap.L().Debug("starting observe and qr code", zap.String("id", id))
	go s.observeConnection(client, id, phoneNumber)

	qrCode := waitForCachedValue(ctx, s.qrCache, id, qrWaitTimeout)
	if qrCode == "" {
		zap.L().Debug("no qr code generated within budget", zap.String("id", id))
		return "", "", ErrAwaitingQR
	}
	if phoneNumber == "" {
		return qrCode, "", nil
	}

	pairingCode := waitForCachedValue(ctx, s.pairingCache, id, pairingWaitTimeout)
	if pairingCode == "" {
		zap.L().Debug("qr code ready but pairing code not generated in time", zap.String("id", id))
	}
	return qrCode, pairingCode, nil
}

// deleteDeviceIfExists derruba o cliente E apaga o device. As duas coisas
// juntas, sempre: um cliente que sobrevive ao próprio device continua com o
// socket aberto e o handler registrado, recebendo mensagens que não consegue
// mais decifrar — toda gravação de identidade morre na chave estrangeira
// `whatsmeow_identity_keys_our_jid_fkey` e todo pedido de reenvio ao aparelho
// falha com "no signal session established". Visto em produção: um número que
// já não estava em `whatsmeow_device` seguia consumindo eventos e derrubando a
// recuperação de mensagem perdida das conexões vivas.
func (s *Whatsmiau) deleteDeviceIfExists(ctx context.Context, client *whatsmeow.Client) error {
	// Vale inclusive quando o logout ou o delete abaixo falham: um cliente
	// órfão que continua conectado é pior do que um device que sobrou no banco.
	defer func() {
		client.RemoveEventHandlers()
		client.Disconnect()
	}()

	if client.IsLoggedIn() {
		if err := client.Logout(ctx); err != nil {
			zap.L().Error("failed to logout", zap.Error(err))
			return err
		}
	}

	if client.Store != nil && client.Store.ID != nil {
		if err := s.container.DeleteDevice(ctx, client.Store); err != nil {
			zap.L().Error("failed to delete device", zap.Error(err))
			return err
		}
	}

	return nil
}

// ownLID devolve o LID da própria conta (`123@lid`, sem device) ou "" quando o
// cliente não existe ou a sessão ainda não tem LID.
func ownLID(client *whatsmeow.Client) string {
	if client == nil || client.Store == nil || client.Store.LID.IsEmpty() {
		return ""
	}
	return client.Store.LID.ToNonAD().String()
}

// OwnLID é o LID da conta da instância, ou "" se desconhecido.
func (s *Whatsmiau) OwnLID(id string) string {
	client, ok := s.clients.Load(id)
	if !ok {
		return ""
	}
	return ownLID(client)
}

func (s *Whatsmiau) Status(id string) (Status, error) {
	client, ok := s.clients.Load(id)
	if !ok {
		return Closed, nil
	}

	if client.IsConnected() && client.IsLoggedIn() {
		return Connected, nil
	}

	// If not connected, but we have a QR code, the state is QrCode
	if _, ok := s.qrCache.Load(id); ok && client.IsConnected() {
		return QrCode, nil
	}

	if client.IsLoggedIn() {
		return Connecting, nil
	}

	return Closed, nil
}

func (s *Whatsmiau) Logout(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	return s.logoutUnlocked(ctx, id)
}

func (s *Whatsmiau) logoutUnlocked(ctx context.Context, id string) error {
	defer s.clearInstanceRuntimeState(id)

	client, ok := s.clients.Load(id)
	if !ok {
		zap.L().Warn("logout: client does not exist", zap.String("id", id))
		return nil
	}

	s.deleteClient(id)
	proxypool.Release(id)
	if err := s.deleteDeviceIfExists(ctx, client); err != nil {
		return err
	}
	return nil
}

// Delete serializes runtime cleanup and Redis deletion with Connect/Restart.
// Together with conditional Redis updates, this prevents late goroutines from
// recreating an instance key after deletion.
func (s *Whatsmiau) Delete(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	if err := s.logoutUnlocked(ctx, id); err != nil {
		return err
	}
	return s.repo.Delete(ctx, id)
}

func (s *Whatsmiau) clearInstanceRuntimeState(id string) {
	// Disconnecting emits no event: without this the observer of a pairing
	// attempt keeps handing out the QRs of a client that is already gone.
	if cancel, ok := s.observerCancel.LoadAndDelete(id); ok {
		cancel()
	}
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.observerRunning.Delete(id)
	s.instanceCache.Delete(id)
	s.connectPhoneNumber.Delete(id)
}

func (s *Whatsmiau) Disconnect(id string) error {
	client, ok := s.clients.Load(id)
	if !ok {
		zap.L().Warn("failed to disconnect (device not loaded)", zap.String("id", id))
		return nil
	}

	client.Disconnect()
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	return nil
}

func (s *Whatsmiau) Restart(ctx context.Context, id string) error {
	lock, _ := s.lockConnection.LoadOrStore(id, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	// Load fresh instance from Redis BEFORE destructive ops
	ctxInst, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()
	instances, err := s.repo.List(ctxInst, id)
	if err != nil {
		return fmt.Errorf("failed to load instance %s: %w", id, err)
	}
	if len(instances) == 0 {
		return fmt.Errorf("instance %s not found in redis", id)
	}
	instance := &instances[0]

	// Clean up existing client
	oldClient, hadClient := s.clients.Load(id)
	if hadClient {
		oldClient.RemoveEventHandlers()
		oldClient.Disconnect()
		s.deleteClient(id)
	}

	// Clear caches
	s.qrCache.Delete(id)
	s.pairingCache.Delete(id)
	s.observerRunning.Delete(id)
	s.instanceCache.Delete(id)

	// Find device: old client's Store, or scan SQL store
	var device *store.Device
	if hadClient && oldClient.Store != nil && oldClient.Store.ID != nil {
		device = oldClient.Store
	} else if instance.RemoteJID != "" {
		jid, parseErr := types.ParseJID(instance.RemoteJID)
		if parseErr != nil {
			return fmt.Errorf("failed to parse RemoteJID %s: %w", instance.RemoteJID, parseErr)
		}
		device, err = s.container.GetDevice(ctx, jid)
		if err != nil {
			return fmt.Errorf("failed to get device for %s: %w", instance.RemoteJID, err)
		}
	}

	if device == nil {
		return fmt.Errorf("instance %s has no saved session — connect via QR code first", id)
	}

	client := whatsmeow.NewClient(device, s.logger)
	configureRecovery(client)
	if err := configProxy(client, id, instance.InstanceProxy); err != nil {
		zap.L().Error("restart: no proxy available", zap.String("id", id), zap.Error(err))
		return err
	}
	client.AddEventHandler(s.Handle(id))
	s.storeClient(id, client)

	if err := client.Connect(); err != nil {
		proxypool.MarkFailed(id, err.Error())
		zap.L().Error("restart: connect failed", zap.String("id", id), zap.Error(err))
		return err
	}

	zap.L().Info("restart: instance restarted successfully", zap.String("id", id))
	return nil
}

func (s *Whatsmiau) InvalidateInstanceCache(id string) {
	s.instanceCache.Delete(id)
}

func (s *Whatsmiau) ApplyPresence(id string, online bool) {
	client, ok := s.clients.Load(id)
	if !ok || !client.IsConnected() {
		return
	}

	state := types.PresenceUnavailable
	if online {
		state = types.PresenceAvailable
	}
	if err := client.SendPresence(context.Background(), state); err != nil {
		zap.L().Error("failed to send presence", zap.String("instance", id), zap.Error(err))
	}
}

func (s *Whatsmiau) GetJidLid(ctx context.Context, id string, jid types.JID) (string, string) {
	newJid, newLid := s.extractJidLid(ctx, id, jid)
	if strings.HasSuffix(newJid, "@lid") {
		newLid = newJid
	}

	return newJid, newLid
}

func (s *Whatsmiau) extractJidLid(ctx context.Context, id string, jid types.JID) (string, string) {
	client, ok := s.clients.Load(id)
	if !ok || client == nil || client.Store == nil || client.Store.LIDs == nil {
		return jid.ToNonAD().String(), ""
	}

	if jid.Server == types.DefaultUserServer {
		lid, err := client.Store.LIDs.GetLIDForPN(ctx, jid)
		if err != nil {
			zap.L().Warn("failed to get lid from store", zap.String("id", id), zap.Error(err))
		}

		return jid.ToNonAD().String(), lid.ToNonAD().String()
	}

	if jid.Server == types.HiddenUserServer {
		lidString := jid.ToNonAD().String()
		pnJID, err := client.Store.LIDs.GetPNForLID(ctx, jid)
		if err != nil {
			zap.L().Warn("failed to get pn for lid", zap.Stringer("lid", jid), zap.Error(err))
			return jid.ToNonAD().String(), lidString
		}

		if !pnJID.IsEmpty() {
			return pnJID.ToNonAD().String(), lidString
		}

		return lidString, lidString
	}

	return jid.ToNonAD().String(), ""
}
