package whatsmiau

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/lib/pq"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"

	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/services"
)

// WhatsApp sends the envelope and the key once each. No test here sends one of
// them a second time to get the message out.

// faultyScheduledStore lets a test fail, or block, single operations.
type faultyScheduledStore struct {
	scheduledStore
	onLookup func(instanceID string) error
	onPutKey func(key *scheduledKey) error
	onDelete func() error
}

func (f *faultyScheduledStore) EnvelopesByRevealKey(ctx context.Context, instanceID, revealKeyID string) ([]*scheduledEnvelope, error) {
	if f.onLookup != nil {
		if err := f.onLookup(instanceID); err != nil {
			return nil, err
		}
	}
	return f.scheduledStore.EnvelopesByRevealKey(ctx, instanceID, revealKeyID)
}

func (f *faultyScheduledStore) PutKey(ctx context.Context, key *scheduledKey) error {
	if f.onPutKey != nil {
		if err := f.onPutKey(key); err != nil {
			return err
		}
	}
	return f.scheduledStore.PutKey(ctx, key)
}

func (f *faultyScheduledStore) DeleteDelivered(ctx context.Context, envelope *scheduledEnvelope, key *scheduledKey) error {
	if f.onDelete != nil {
		if err := f.onDelete(); err != nil {
			return err
		}
	}
	return f.scheduledStore.DeleteDelivered(ctx, envelope, key)
}

var errScheduledTest = errors.New("database is down")

// later moves the clock past every retry delay.
func later(service *Whatsmiau) {
	now := service.scheduled.now().Add(2 * scheduledRetryMax)
	service.scheduled.now = func() time.Time { return now }
}

func expectNothingStored(t *testing.T, backend *scheduledTestBackend) {
	t.Helper()
	if held, keys := backend.heldCount(t, scheduledTestRevealKeyID), backend.keyCount(t); held != 0 || keys != 0 {
		t.Fatalf("envelope and key must go together after the delivery, %d and %d left", held, keys)
	}
}

func TestScheduledB1DatabaseFailureOnReveal(t *testing.T) {
	backend := newScheduledTestBackend(t)
	store := &faultyScheduledStore{scheduledStore: backend.open()}
	service := backend.serviceWith(store)
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))

	store.onLookup = func(string) error { return errScheduledTest }
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectNoUpsert(t, service, "while the database fails")

	store.onLookup = nil
	service.sweepScheduled()
	expectRevealed(t, service, "MSG-1", "olá", false)
	expectNothingStored(t, backend)
}

func TestScheduledB1KeySurvivesFailedWrites(t *testing.T) {
	backend := newScheduledTestBackend(t)
	attempts := 0
	store := &faultyScheduledStore{scheduledStore: backend.open()}
	service := backend.serviceWith(store)
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))

	store.onPutKey = func(*scheduledKey) error { attempts++; return errScheduledTest }
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	if attempts != scheduledPersistAttempts {
		t.Fatalf("the key must be written with %d attempts, got %d", scheduledPersistAttempts, attempts)
	}
	service.scheduled.saveUnsavedKeys()
	service.sweepScheduled()
	expectNoUpsert(t, service, "while the database fails")

	store.onPutKey = nil
	service.scheduled.saveUnsavedKeys()
	service.sweepScheduled()
	expectRevealed(t, service, "MSG-1", "olá", false)
	expectNothingStored(t, backend)
}

func scheduledTestKeys(backend *scheduledTestBackend, now time.Time, ids ...string) []*scheduledKey {
	keys := make([]*scheduledKey, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, &scheduledKey{InstanceID: backend.instanceID, RevealKeyID: id, Kind: scheduledKeyReveal,
			RevealKey: scheduledTestKey, CreatedAt: now.Unix()})
	}
	return keys
}

func unsavedKeyIDs(service *Whatsmiau) []string {
	var ids []string
	for _, key := range service.scheduled.unsaved {
		ids = append(ids, key.RevealKeyID)
	}
	return ids
}

func TestScheduledUnsavedKeysDoNotHoldEachOther(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	store := &faultyScheduledStore{scheduledStore: backend.open()}
	service := backend.serviceWith(store)
	sm := service.scheduled
	stored := func(id string) bool {
		keys, err := backend.open().KeysByRevealKey(context.Background(), backend.instanceID, id)
		if err != nil {
			t.Fatalf("list keys: %v", err)
		}
		return len(keys) == 1
	}

	var tried []string
	failures := map[string]error{"bad": &pq.Error{Code: "22021"}}
	store.onPutKey = func(key *scheduledKey) error {
		tried = append(tried, key.RevealKeyID)
		return failures[key.RevealKeyID]
	}
	sm.unsaved = append(scheduledTestKeys(backend, sm.now().Add(-scheduledRetention-time.Hour), "old"),
		scheduledTestKeys(backend, sm.now(), "bad", "good")...)
	sm.saveUnsavedKeys()
	if !stored("good") || stored("bad") || stored("old") {
		t.Fatal("only the key the database takes must be stored")
	}
	if got := unsavedKeyIDs(service); !slices.Equal(got, []string{"bad"}) {
		t.Fatalf("only the refused key stays in memory, got %v", got)
	}
	if logs.FilterMessage("scheduled message key could never be stored, discarding it").Len() != 1 {
		t.Fatal("discarding the old key must leave an error")
	}

	// With the database out of reach the others are not tried, nor lost.
	for _, down := range []error{context.DeadlineExceeded, driver.ErrBadConn, &pq.Error{Code: "57P01"},
		&net.OpError{Op: "dial", Err: errScheduledTest}} {
		tried = nil
		failures = map[string]error{"first": down}
		sm.unsaved = scheduledTestKeys(backend, sm.now(), "first", "second")
		sm.saveUnsavedKeys()
		if !slices.Equal(tried, []string{"first"}) {
			t.Fatalf("%v: must stop at the first key, tried %v", down, tried)
		}
		if got := unsavedKeyIDs(service); !slices.Equal(got, []string{"second", "first"}) {
			t.Fatalf("%v: both keys must be kept, got %v", down, got)
		}
	}
}

func TestScheduledKeyWithInvalidIDIsRefused(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	for _, id := range []string{"rk\x00", "rk\xff"} {
		reveal := scheduledRevealEvent(scheduledTestKey)
		reveal.RevealKeyID = id
		if _, ok := service.recordScheduledNotice(backend.instanceID, reveal); ok || len(service.scheduled.unsaved) != 0 {
			t.Fatalf("%q must be neither stored nor kept in memory", id)
		}
	}
}

func TestScheduledRefusedContentIsGivenUp(t *testing.T) {
	for status, limited := range map[int]bool{
		http.StatusBadRequest: true, http.StatusRequestEntityTooLarge: true, http.StatusUnprocessableEntity: true,
		http.StatusUnauthorized: false, http.StatusNotFound: false, http.StatusTooManyRequests: false,
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			logs := observeScheduledLogs(t)
			backend := newScheduledTestBackend(t)
			service := backend.service()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			defer server.Close()
			instance := *backend.instance()
			instance.Webhook.Url = server.URL
			service.instanceCache.Store(backend.instanceID, instance)

			backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
			backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
			attempts := 0
			for range scheduledMaxRefusals + 4 {
				if len(service.emitter) > 0 {
					attempts++
					service.processEmit(<-service.emitter)
				}
				later(service)
				service.sweepScheduled()
			}

			want := scheduledMaxRefusals + 4
			if limited {
				want = scheduledMaxRefusals
			}
			if attempts != want {
				t.Fatalf("expected %d attempts, got %d", want, attempts)
			}
			if gaveUp := logs.FilterMessage("webhook keeps refusing the scheduled message, giving up on it").Len(); (gaveUp == 1) != limited {
				t.Fatalf("giving up must be logged once and only for refused content, got %d", gaveUp)
			}
			if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
				t.Fatal("the envelope must stay stored until it is pruned")
			}
		})
	}
}

func TestScheduledPruneIsLogged(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "nunca abre"))

	now := time.Now().Add(scheduledRetention + time.Hour)
	service.scheduled.now = func() time.Time { return now }
	service.sweepScheduled()
	entries := logs.FilterMessage("scheduled messages discarded without being delivered").
		FilterField(zap.String("instance", backend.instanceID)).All()
	if len(entries) != 1 || entries[0].ContextMap()["count"] != int64(1) ||
		fmt.Sprint(entries[0].ContextMap()["message_ids"]) != "[MSG-1]" {
		t.Fatalf("the discarded envelope must be logged, got %v", entries)
	}
}

func TestScheduledB1RestartDuringDelivery(t *testing.T) {
	backend := newScheduledTestBackend(t)
	before := backend.service()
	backend.receive(before, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
	backend.receive(before, ownScheduledEnvelopeEvent(t, "OWN-1", "minha"))
	backend.reveal(before, scheduledRevealEvent(scheduledTestKey))
	if len(before.emitter) == 0 {
		t.Fatal("the message should be waiting for the webhook")
	}

	// The process dies with the message still in the emitter queue.
	after := backend.service()
	after.sweepScheduled()
	expectRevealed(t, after, "MSG-1", "olá", false)

	backend.post(after, scheduledPostSuccess)
	if len(after.emitter) != 1 {
		t.Fatal("the own message should be waiting for the webhook")
	}
	final := backend.service()
	final.sweepScheduled()
	expectRevealed(t, final, "OWN-1", "minha", true)
}

func TestScheduledB1PanicDuringDelivery(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))

	emitterQueue := service.emitter
	closed := make(chan emitter)
	close(closed)
	service.emitter = closed // sending panics
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))

	service.emitter = emitterQueue
	later(service)
	service.sweepScheduled()
	expectRevealed(t, service, "MSG-1", "olá", false)
	expectNothingStored(t, backend)
}

// A member of the group repeats the key id of another. Their address is a LID
// the device cannot map, so it cannot be ruled out as the owner of the key.
func TestScheduledB2KeyKeptWhenAnotherEnvelopeRepeatsItsID(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	group := types.NewJID("120363000000000000", types.GroupServer)

	forged := scheduledEnvelopeEvent(t, "MSG-9", "x")
	forged.Info.Chat, forged.Info.IsGroup = group, true
	forged.Info.Sender = types.NewJID("987654321", types.HiddenUserServer)
	forged.Message.ConditionalRevealMessage = sealScheduled(t, bytes.Repeat([]byte{1}, 32), &waE2E.Message{Conversation: proto.String("x")})
	backend.receive(service, forged)

	reveal := scheduledRevealEvent(scheduledTestKey)
	reveal.ChatJID = group
	backend.reveal(service, reveal)
	expectNoUpsert(t, service, "with the forged envelope alone")

	// The forger's own key must not replace the first one either.
	forgedReveal := scheduledRevealEvent(bytes.Repeat([]byte{2}, 32))
	forgedReveal.ChatJID, forgedReveal.SenderJID = group, forged.Info.Sender
	backend.reveal(service, forgedReveal)

	real := scheduledEnvelopeEvent(t, "MSG-1", "a verdadeira")
	real.Info.Chat, real.Info.IsGroup = group, true
	backend.receive(service, real)
	expectRevealed(t, service, "MSG-1", "a verdadeira", false)
}

func TestScheduledB3KeptWhileTheInstanceHasNoClient(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))

	client, _ := service.clients.LoadAndDelete(backend.instanceID)
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectNoUpsert(t, service, "without a client")
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
		t.Fatal("a message that was not emitted must stay stored")
	}

	service.clients.Store(backend.instanceID, client)
	later(service)
	service.sweepScheduled()
	expectRevealed(t, service, "MSG-1", "olá", false)
	expectNothingStored(t, backend)
}

func TestScheduledC1SlowInstanceDoesNotHoldTheOthers(t *testing.T) {
	backend := newScheduledTestBackend(t)
	unblock := make(chan struct{})
	entered := make(chan struct{})
	slowID := backend.instanceID + "-slow"
	store := &faultyScheduledStore{scheduledStore: backend.open()}
	service := backend.serviceWith(store)
	slow := *backend.instance()
	slow.ID = slowID
	service.instanceCache.Store(slowID, slow)
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))

	store.onLookup = func(instanceID string) error {
		if instanceID == slowID {
			close(entered)
			<-unblock
			return errScheduledTest
		}
		return nil
	}
	reveal := scheduledRevealEvent(scheduledTestKey)
	reveal.RevealKeyID = "slow"
	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		service.handleScheduledNotice(slowID, reveal)
	}()
	<-entered

	done := make(chan struct{})
	go func() {
		defer close(done)
		backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		close(unblock)
		<-slowDone
		<-done
		t.Fatal("an instance waited for the database call of another")
	}
	close(unblock)
	<-slowDone
	expectRevealed(t, service, "MSG-1", "olá", false)
}

func TestScheduledC2SenderCannotFillTheDatabase(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	store := backend.open()
	for i := range scheduledMaxPerSender {
		if err := store.PutEnvelope(context.Background(), &scheduledEnvelope{
			InstanceID: backend.instanceID, RevealKeyID: fmt.Sprintf("flood-%d", i), MessageID: fmt.Sprintf("F-%d", i),
			ChatJID: scheduledTestChat.String(), SenderJID: scheduledTestChat.String(), Event: []byte("{}"), CreatedAt: time.Now().Unix(),
		}); err != nil {
			t.Fatalf("fill: %v", err)
		}
	}

	extra := scheduledEnvelopeEvent(t, "MSG-1", "uma a mais")
	extra.RawMessage = extra.Message // as whatsmeow delivers it
	backend.receive(service, extra)
	upserts := drainUpserts(t, service)
	if len(upserts) != 1 || upserts[0].Key.Id != "MSG-1" {
		t.Fatalf("past the limit the envelope must go out as a notice, got %d message(s)", len(upserts))
	}
	if raw, _ := json.Marshal(upserts[0]); !bytes.Contains(raw, []byte("conditionalRevealMessage")) {
		t.Fatalf("the notice must carry the envelope, got %s", raw)
	}
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("past the limit nothing more is stored")
	}

	another := scheduledEnvelopeEvent(t, "MSG-2", "outra pessoa")
	another.Info.Chat = types.NewJID("5511777777777", types.DefaultUserServer)
	another.Info.Sender = another.Info.Chat
	backend.receive(service, another)
	expectNoUpsert(t, service, "for a sender under the limit")
}

func TestScheduledC4TablesAreCreatedLater(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.serviceWith(nil)
	broken := true
	service.scheduled.open = func(context.Context) (scheduledStore, error) {
		if broken {
			return nil, errScheduledTest
		}
		return backend.open(), nil
	}

	if service.scheduled.ensureOpen() {
		t.Fatal("the tables could not be created")
	}
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-0", "x"))
	if upserts := drainUpserts(t, service); len(upserts) != 1 {
		t.Fatalf("without tables the envelope must go out as a notice, got %d", len(upserts))
	}
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	if logs.FilterLevelExact(zapcore.ErrorLevel).Len() < 3 {
		t.Fatalf("tables, envelope and key must each leave an error, got %v", logs.All())
	}

	broken = false
	if !service.scheduled.ensureOpen() {
		t.Fatal("the tables must be tried again")
	}
	service.scheduled.saveUnsavedKeys()
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
	expectRevealed(t, service, "MSG-1", "olá", false)
}

func TestScheduledC4MissingSetupIsLogged(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()
	service.scheduled = nil

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "x"))
	drainUpserts(t, service)
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	backend.receive(service, unscheduleEvent("MSG-1", scheduledTestChat, false))
	if got := logs.FilterLevelExact(zapcore.ErrorLevel).Len(); got != 3 {
		t.Fatalf("envelope, key and cancellation must each leave an error, got %d: %v", got, logs.All())
	}
}

// The offline backlog arrives while the client is still connecting.
func TestScheduledC5HandlersAreInPlaceBeforeConnecting(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	client, _ := service.clients.Load(backend.instanceID)

	service.startClients([]*whatsmeow.Client{client}, func(client *whatsmeow.Client) {
		client.DangerousInternals().DispatchEvent(scheduledRevealEvent(scheduledTestKey))
	})

	deadline := time.Now().Add(3 * time.Second)
	for backend.keyCount(t) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("a key that arrives during the connection must be stored")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestScheduledC6KeptUntilTheWebhookAccepts(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	var status atomic.Int32
	status.Store(http.StatusBadRequest)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()
	instance := *backend.instance()
	instance.Webhook.Url = server.URL
	service.instanceCache.Store(backend.instanceID, instance)

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
		t.Fatal("nothing may be deleted while the message waits for the webhook")
	}
	service.processEmit(<-service.emitter)
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 || backend.keyCount(t) != 1 {
		t.Fatal("a refused message must be kept with its key")
	}

	status.Store(http.StatusOK)
	service.sweepScheduled()
	if len(service.emitter) != 0 {
		t.Fatal("the next attempt must wait a while")
	}
	later(service)
	service.sweepScheduled()
	service.processEmit(<-service.emitter)
	expectNothingStored(t, backend)
}

var startScheduledTestRedis = sync.OnceValues(miniredis.Run)

// useScheduledTestRedis keeps one server for the whole run, as services.Redis
// connects only once.
func useScheduledTestRedis(t *testing.T) {
	t.Helper()
	redis, err := startScheduledTestRedis()
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	redis.FlushAll()
	env.Env.RedisURL = redis.Addr()
}

func TestScheduledC6DeletedOnceInTheRetryQueue(t *testing.T) {
	useScheduledTestRedis(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	instance := *backend.instance()
	instance.Webhook.Url = server.URL
	service.instanceCache.Store(backend.instanceID, instance)

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	service.processEmit(<-service.emitter)
	if n, err := services.Redis().ZCard(context.Background(), webhookRetryKey).Result(); err != nil || n != 1 {
		t.Fatalf("the message must be in the retry queue, got %d (err %v)", n, err)
	}
	expectNothingStored(t, backend)
}

func TestScheduledC7RestartAfterLateEnvelope(t *testing.T) {
	backend := newScheduledTestBackend(t)
	before := backend.service()
	backend.reveal(before, scheduledRevealEvent(scheduledTestKey))
	backend.receive(before, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
	if len(before.emitter) != 1 {
		t.Fatal("the message should be waiting for the webhook")
	}

	after := backend.service()
	after.sweepScheduled()
	expectRevealed(t, after, "MSG-1", "olá", false)
	expectNothingStored(t, backend)
}

func TestScheduledO1ProvenSenderWins(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	group := types.NewJID("120363000000000000", types.GroupServer)

	unknown := scheduledEnvelopeEvent(t, "MSG-9", "de um LID sem par")
	unknown.Info.Chat, unknown.Info.IsGroup = group, true
	unknown.Info.Sender = types.NewJID("987654321", types.HiddenUserServer)
	backend.receive(service, unknown)
	real := scheduledEnvelopeEvent(t, "MSG-1", "a verdadeira")
	real.Info.Chat, real.Info.IsGroup = group, true
	backend.receive(service, real)

	reveal := scheduledRevealEvent(scheduledTestKey)
	reveal.ChatJID = group
	backend.reveal(service, reveal)
	expectRevealed(t, service, "MSG-1", "a verdadeira", false)
}

func TestScheduledDeliveredOnceWhenTheDeletionFails(t *testing.T) {
	backend := newScheduledTestBackend(t)
	store := &faultyScheduledStore{scheduledStore: backend.open()}
	service := backend.serviceWith(store)
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))

	store.onDelete = func() error { return errScheduledTest }
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectRevealed(t, service, "MSG-1", "olá", false)

	store.onDelete = nil
	later(service)
	service.sweepScheduled()
	expectNoUpsert(t, service, "when only the deletion was missing")
	expectNothingStored(t, backend)
}

func TestScheduledSweepDoesNotRepeatAFailureEveryTime(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "x"))
	backend.reveal(service, scheduledRevealEvent(bytes.Repeat([]byte{1}, 32)))

	service.sweepScheduled()
	service.sweepScheduled()
	if got := logs.FilterMessage("failed to decrypt scheduled message").Len(); got != 1 {
		t.Fatalf("a sweep right after a failure must stay quiet, got %d errors", got)
	}
	later(service)
	service.sweepScheduled()
	if got := logs.FilterMessage("failed to decrypt scheduled message").Len(); got != 2 {
		t.Fatalf("the envelope must be tried again later, got %d errors", got)
	}
}

func TestScheduledEnvelopeCannotCarryACommand(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	envelope := scheduledEnvelopeEvent(t, "MSG-1", "")
	envelope.Message.ConditionalRevealMessage = sealScheduled(t, scheduledTestKey, &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key:  &waCommon.MessageKey{ID: proto.String("OTHER")},
		},
	})
	backend.receive(service, envelope)
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	if len(service.emitter) != 0 {
		t.Fatal("a deletion inside an envelope must not reach the webhook")
	}
}
