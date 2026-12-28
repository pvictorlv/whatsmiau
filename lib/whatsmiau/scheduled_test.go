package whatsmiau

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/puzpuzpuz/xsync/v4"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"

	"github.com/verbeux-ai/whatsmiau/models"
)

// memScheduledStore stands in for the database. It keeps only bytes, like the
// real one, so "restart" tests can hand it to a brand new service.
type memScheduledStore struct {
	mu        sync.Mutex
	envelopes map[string]scheduledEnvelope
	keys      map[string]scheduledKey
	failWith  error
}

func newMemScheduledStore() *memScheduledStore {
	return &memScheduledStore{envelopes: map[string]scheduledEnvelope{}, keys: map[string]scheduledKey{}}
}

func (m *memScheduledStore) PutEnvelope(_ context.Context, envelope *scheduledEnvelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failWith != nil {
		return m.failWith
	}
	m.envelopes[scheduledFlightKey(envelope)] = *envelope
	return nil
}

func (m *memScheduledStore) filterEnvelopes(match func(scheduledEnvelope) bool) ([]*scheduledEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failWith != nil {
		return nil, m.failWith
	}
	var found []*scheduledEnvelope
	for _, envelope := range m.envelopes {
		if match(envelope) {
			found = append(found, &envelope)
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].MessageID < found[j].MessageID })
	return found, nil
}

func (m *memScheduledStore) EnvelopesByRevealKey(_ context.Context, instanceID, revealKeyID string) ([]*scheduledEnvelope, error) {
	return m.filterEnvelopes(func(e scheduledEnvelope) bool {
		return e.InstanceID == instanceID && e.RevealKeyID == revealKeyID
	})
}

func (m *memScheduledStore) EnvelopesByMessageID(_ context.Context, instanceID, messageID string) ([]*scheduledEnvelope, error) {
	return m.filterEnvelopes(func(e scheduledEnvelope) bool {
		return e.InstanceID == instanceID && e.MessageID == messageID
	})
}

func (m *memScheduledStore) DeleteEnvelope(_ context.Context, envelope *scheduledEnvelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failWith != nil {
		return m.failWith
	}
	delete(m.envelopes, scheduledFlightKey(envelope))
	return nil
}

func memKeyID(key *scheduledKey) string {
	return strings.Join([]string{key.InstanceID, key.RevealKeyID, key.Kind, key.ChatJID, key.SenderJID}, "\x00")
}

func (m *memScheduledStore) PutKey(_ context.Context, key *scheduledKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failWith != nil {
		return m.failWith
	}
	m.keys[memKeyID(key)] = *key
	return nil
}

func (m *memScheduledStore) KeysByRevealKey(_ context.Context, instanceID, revealKeyID string) ([]*scheduledKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failWith != nil {
		return nil, m.failWith
	}
	var found []*scheduledKey
	for _, key := range m.keys {
		if key.InstanceID == instanceID && key.RevealKeyID == revealKeyID {
			found = append(found, &key)
		}
	}
	sort.Slice(found, func(i, j int) bool { return memKeyID(found[i]) < memKeyID(found[j]) })
	return found, nil
}

func (m *memScheduledStore) HasEnvelope(_ context.Context, envelope *scheduledEnvelope) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.envelopes[scheduledFlightKey(envelope)]
	return ok, m.failWith
}

func (m *memScheduledStore) CountFromSender(_ context.Context, instanceID, senderJID, exceptMessageID string) (int, error) {
	found, err := m.filterEnvelopes(func(e scheduledEnvelope) bool {
		return e.InstanceID == instanceID && e.SenderJID == senderJID && e.MessageID != exceptMessageID
	})
	return len(found), err
}

func (m *memScheduledStore) DeleteDelivered(ctx context.Context, envelope *scheduledEnvelope, key *scheduledKey) error {
	if err := m.DeleteEnvelope(ctx, envelope); err != nil || key == nil {
		return err
	}
	if left, err := m.EnvelopesByRevealKey(ctx, key.InstanceID, key.RevealKeyID); err != nil || len(left) > 0 {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.keys, memKeyID(key))
	return nil
}

func (m *memScheduledStore) Ready(ctx context.Context, now int64, after scheduledRef, limit int) ([]scheduledRef, error) {
	found, err := m.filterEnvelopes(func(e scheduledEnvelope) bool {
		if e.InstanceID < after.InstanceID || (e.InstanceID == after.InstanceID && e.RevealKeyID <= after.RevealKeyID) {
			return false
		}
		if !e.FromMe && len(e.RevealKey) > 0 && e.ScheduledAt > 0 && e.ScheduledAt <= now {
			return true
		}
		for _, key := range m.keys {
			if key.InstanceID == e.InstanceID && key.RevealKeyID == e.RevealKeyID {
				return true
			}
		}
		return false
	})
	seen := map[scheduledRef]bool{}
	var refs []scheduledRef
	for _, envelope := range found {
		ref := scheduledRef{envelope.InstanceID, envelope.RevealKeyID}
		if !seen[ref] {
			seen[ref] = true
			refs = append(refs, ref)
		}
	}
	sort.Slice(refs, func(i, j int) bool {
		return refs[i].InstanceID+"\x00"+refs[i].RevealKeyID < refs[j].InstanceID+"\x00"+refs[j].RevealKeyID
	})
	return refs[:min(len(refs), limit)], err
}

func (m *memScheduledStore) DeleteOlderThan(_ context.Context, createdBefore int64) ([]scheduledExpired, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var expired []scheduledExpired
	for id, envelope := range m.envelopes {
		if envelope.CreatedAt < createdBefore {
			delete(m.envelopes, id)
			expired = append(expired, scheduledExpired{envelope.InstanceID, envelope.MessageID})
		}
	}
	for id, key := range m.keys {
		if key.CreatedAt < createdBefore {
			delete(m.keys, id)
		}
	}
	return expired, nil
}

// openScheduledTestDB opens TEST_DB_URL, a Postgres unless TEST_DB_DRIVER names
// another registered driver (then taken for SQLite).
func openScheduledTestDB(url string) (db *sql.DB, dialect string, err error) {
	name := os.Getenv("TEST_DB_DRIVER")
	if name == "" {
		name = "postgres"
	}
	dialect = name
	if name != "postgres" {
		dialect = "sqlite3"
	}
	db, err = sql.Open(name, url)
	return db, dialect, err
}

// scheduledTestBackend gives every test its own instance id and a way to open
// the store again, as a restarted process would. With TEST_DB_URL set the tests
// run against a real database; otherwise against the in-memory stand-in.
type scheduledTestBackend struct {
	instanceID string
	open       func() scheduledStore
}

func newScheduledTestBackend(t *testing.T) *scheduledTestBackend {
	t.Helper()
	instanceID := fmt.Sprintf("sched-%d", time.Now().UnixNano())

	url := os.Getenv("TEST_DB_URL")
	if url == "" {
		mem := newMemScheduledStore()
		return &scheduledTestBackend{instanceID: instanceID, open: func() scheduledStore { return mem }}
	}

	open := func() scheduledStore {
		db, dialect, err := openScheduledTestDB(url)
		if err != nil {
			t.Fatalf("open database: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		store, err := newSQLScheduledStore(context.Background(), db, dialect)
		if err != nil {
			t.Fatalf("create scheduled store: %v", err)
		}
		return store
	}
	t.Cleanup(func() {
		db, _, err := openScheduledTestDB(url)
		if err != nil {
			return
		}
		defer db.Close()
		_, _ = db.Exec(`DELETE FROM whatsmiau_scheduled_envelopes WHERE instance_id LIKE $1 || '%'`, instanceID)
		_, _ = db.Exec(`DELETE FROM whatsmiau_scheduled_keys WHERE instance_id LIKE $1 || '%'`, instanceID)
	})
	return &scheduledTestBackend{instanceID: instanceID, open: open}
}

// service builds a fresh process: nothing in memory survives from another one.
func (b *scheduledTestBackend) service() *Whatsmiau {
	return b.serviceWith(b.open())
}

func (b *scheduledTestBackend) serviceWith(store scheduledStore) *Whatsmiau {
	service := &Whatsmiau{
		clients:          xsync.NewMap[string, *whatsmeow.Client](),
		callClients:      xsync.NewMap[string, *meowcaller.Client](),
		instanceCache:    xsync.NewMap[string, models.Instance](),
		emitter:          make(chan emitter, 16),
		handlerSemaphore: make(chan struct{}, 4),
		streamClient:     http.DefaultClient,
		scheduled:        newScheduledMessages(store),
	}
	service.scheduled.retryDelay = time.Millisecond
	service.scheduled.online = func(client *whatsmeow.Client) bool { return client != nil }
	service.clients.Store(b.instanceID, &whatsmeow.Client{})
	service.instanceCache.Store(b.instanceID, *b.instance())
	return service
}

func (b *scheduledTestBackend) instance() *models.Instance {
	return &models.Instance{ID: b.instanceID, Webhook: models.InstanceWebhook{
		Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT", "MESSAGES_DELETE"},
	}}
}

func (b *scheduledTestBackend) heldCount(t *testing.T, revealKeyID string) int {
	t.Helper()
	envelopes, err := b.open().EnvelopesByRevealKey(context.Background(), b.instanceID, revealKeyID)
	if err != nil {
		t.Fatalf("list envelopes: %v", err)
	}
	return len(envelopes)
}

func (b *scheduledTestBackend) keyCount(t *testing.T) int {
	t.Helper()
	keys, err := b.open().KeysByRevealKey(context.Background(), b.instanceID, scheduledTestRevealKeyID)
	if err != nil {
		t.Fatalf("list keys: %v", err)
	}
	return len(keys)
}

const scheduledTestRevealKeyID = "rk-1"

var (
	scheduledTestKey  = bytes.Repeat([]byte{0x2a}, 32)
	scheduledTestIV   = bytes.Repeat([]byte{0x07}, 12)
	scheduledTestWhen = time.Date(2026, time.December, 28, 18, 30, 0, 0, time.UTC)
	scheduledTestChat = types.NewJID("5511999999999", types.DefaultUserServer)
)

func sealScheduled(t *testing.T, key []byte, inner *waE2E.Message) *waE2E.ConditionalRevealMessage {
	t.Helper()
	plaintext, err := proto.Marshal(inner)
	if err != nil {
		t.Fatalf("marshal inner message: %v", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	return &waE2E.ConditionalRevealMessage{
		EncPayload:                   gcm.Seal(nil, scheduledTestIV, plaintext, nil),
		EncIV:                        scheduledTestIV,
		ConditionalRevealMessageType: waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE.Enum(),
		RevealKeyID:                  proto.String(scheduledTestRevealKeyID),
	}
}

// scheduledEnvelopeEvent is what the device receives when somebody schedules
// "text": the envelope, stamped with the moment of scheduling.
func scheduledEnvelopeEvent(t *testing.T, messageID, text string) *events.Message {
	t.Helper()
	inner := &waE2E.Message{Conversation: proto.String(text)}
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:   scheduledTestChat,
				Sender: scheduledTestChat,
			},
			ID:        messageID,
			PushName:  "Cliente",
			Type:      "text",
			Timestamp: scheduledTestWhen.Add(-3 * time.Hour),
		},
		Message: &waE2E.Message{ConditionalRevealMessage: sealScheduled(t, scheduledTestKey, inner)},
	}
}

// ownScheduledEnvelopeEvent is a message scheduled on the phone of this
// account: the envelope arrives together with its key.
func ownScheduledEnvelopeEvent(t *testing.T, messageID, text string) *events.Message {
	t.Helper()
	event := scheduledEnvelopeEvent(t, messageID, text)
	event.Info.IsFromMe = true
	event.Info.Sender = types.NewJID("5511888888888", types.DefaultUserServer)
	event.Info.MsgMetaInfo.ScheduledMessage = &types.ScheduledMessageMeta{
		ScheduledTimestamp: scheduledTestWhen,
		RevealKeyID:        scheduledTestRevealKeyID,
		RevealKey:          scheduledTestKey,
	}
	return event
}

func scheduledRevealEvent(key []byte) *events.ScheduledMessageReveal {
	reveal := &events.ScheduledMessageReveal{
		ChatJID:     scheduledTestChat,
		SenderJID:   scheduledTestChat,
		RevealKeyID: scheduledTestRevealKeyID,
		RevealKey:   key,
	}
	reveal.ScheduledTimestamp.Time = scheduledTestWhen
	return reveal
}

func unscheduleEvent(messageID string, sender types.JID, fromMe bool) *events.Message {
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: scheduledTestChat, Sender: sender, IsFromMe: fromMe},
			ID:            "cancel-1",
			Timestamp:     scheduledTestWhen.Add(-time.Hour),
		},
		Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE.Enum(),
			Key:  &waCommon.MessageKey{ID: proto.String(messageID)},
		}},
	}
}

// drainUpserts plays a webhook that accepts everything.
func drainUpserts(t *testing.T, service *Whatsmiau) []*WookMessageData {
	t.Helper()
	return drainUpsertsAs(t, service, true)
}

func drainUpsertsAs(t *testing.T, service *Whatsmiau, delivered bool) []*WookMessageData {
	t.Helper()
	var upserts []*WookMessageData
	for {
		select {
		case emitted := <-service.emitter:
			event, ok := emitted.data.(*WookEvent[WookMessageData])
			if !ok {
				t.Fatalf("unexpected webhook payload %T", emitted.data)
			}
			if event.Event != WookMessagesUpsert {
				t.Fatalf("unexpected webhook event %q", event.Event)
			}
			upserts = append(upserts, event.Data)
			if emitted.done != nil {
				emitted.done(delivered, 0)
			}
		default:
			return upserts
		}
	}
}

func expectNoUpsert(t *testing.T, service *Whatsmiau, when string) {
	t.Helper()
	if upserts := drainUpserts(t, service); len(upserts) != 0 {
		t.Fatalf("%s: nothing may reach the webhook, got %d message(s)", when, len(upserts))
	}
}

// expectRevealed asserts the one thing the consumer relies on: a single normal
// message, with the id of the envelope and the scheduled time.
func expectRevealed(t *testing.T, service *Whatsmiau, messageID, text string, fromMe bool) {
	t.Helper()
	upserts := drainUpserts(t, service)
	if len(upserts) != 1 {
		t.Fatalf("expected exactly one message on the webhook, got %d", len(upserts))
	}
	got := upserts[0]
	if got.Key == nil || got.Key.Id != messageID {
		t.Fatalf("the revealed message must keep the original id %q, got %+v", messageID, got.Key)
	}
	if got.Key.FromMe != fromMe {
		t.Fatalf("fromMe: want %v, got %v", fromMe, got.Key.FromMe)
	}
	if got.MessageTimestamp != int(scheduledTestWhen.Unix()) {
		t.Fatalf("messageTimestamp must be the scheduled time %d, got %d", scheduledTestWhen.Unix(), got.MessageTimestamp)
	}
	if got.Message == nil || got.Message.Conversation != text {
		t.Fatalf("expected text %q, got %+v", text, got.Message)
	}
	if got.MessageType != "conversation" {
		t.Fatalf("expected an ordinary text message, got type %q", got.MessageType)
	}

	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	if bytes.Contains(raw, []byte("conditionalRevealMessage")) {
		t.Fatalf("the envelope must not reach the consumer: %s", raw)
	}
}

func observeScheduledLogs(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zapcore.InfoLevel)
	restore := zap.ReplaceGlobals(zap.New(core))
	t.Cleanup(restore)
	return logs
}

func (b *scheduledTestBackend) receive(service *Whatsmiau, e *events.Message) {
	instance := b.instance()
	service.handleMessageEvent(b.instanceID, instance, e, webhookEventMap(instance.Webhook.Events))
}

func (b *scheduledTestBackend) reveal(service *Whatsmiau, e *events.ScheduledMessageReveal) {
	service.handleScheduledNotice(b.instanceID, e)
}

func (b *scheduledTestBackend) post(service *Whatsmiau, status string) {
	service.handleScheduledNotice(b.instanceID, &events.ScheduledMessagePost{
		ChatJID:     scheduledTestChat,
		RevealKeyID: scheduledTestRevealKeyID,
		Status:      status,
	})
}

func TestScheduledMessageIsHeldUntilItsKeyArrives(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "Quero 1 gás de 13 kg"))
	expectNoUpsert(t, service, "when the message is scheduled")
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
		t.Fatal("the envelope must be stored")
	}

	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectRevealed(t, service, "MSG-1", "Quero 1 gás de 13 kg", false)
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("the envelope must be forgotten once delivered")
	}

	// WhatsApp may repeat a notification: the message goes out once.
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectNoUpsert(t, service, "on a repeated key")
}

func TestScheduledMessageKeyBeforeEnvelope(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectNoUpsert(t, service, "with the key alone")
	if logs.FilterMessage("scheduled message key arrived without its envelope, keeping the key").Len() != 1 {
		t.Fatalf("a key without envelope must be logged, got %v", logs.All())
	}

	// The key survives a restart too.
	service = backend.service()
	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "olá"))
	expectRevealed(t, service, "MSG-1", "olá", false)
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("nothing must stay stored after the delivery")
	}

	if keys := backend.keyCount(t); keys != 0 {
		t.Fatalf("the used key must be deleted, %d left", keys)
	}
}

func TestScheduledMessageCancelledNeverReachesTheWebhook(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "esquece"))

	// Somebody else cannot cancel it.
	backend.receive(service, unscheduleEvent("MSG-1", types.NewJID("5511777777777", types.DefaultUserServer), false))
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
		t.Fatal("a cancellation from another sender must be ignored")
	}

	backend.receive(service, unscheduleEvent("MSG-1", scheduledTestChat, false))
	expectNoUpsert(t, service, "on cancellation")
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("the cancelled envelope must be deleted")
	}
	if logs.FilterMessage("scheduled message cancelled before its time, discarded").Len() != 1 {
		t.Fatalf("the cancellation must be logged, got %v", logs.All())
	}

	// Even if a key showed up later there is nothing left to open.
	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectNoUpsert(t, service, "after the cancellation")
}

func TestScheduledMessageSurvivesRestart(t *testing.T) {
	backend := newScheduledTestBackend(t)

	before := backend.service()
	backend.receive(before, scheduledEnvelopeEvent(t, "MSG-1", "depois do reinício"))
	expectNoUpsert(t, before, "before the restart")

	after := backend.service()
	backend.reveal(after, scheduledRevealEvent(scheduledTestKey))
	expectRevealed(t, after, "MSG-1", "depois do reinício", false)
}

// Both halves of an envelope that does not open are kept, and the key still
// serves the envelope it belongs to. WhatsApp sends the key only once.
func TestScheduledMessageDecryptFailureKeepsBothHalves(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()

	other := scheduledEnvelopeEvent(t, "MSG-0", "lacrada com outra chave")
	other.Message.ConditionalRevealMessage = sealScheduled(t, bytes.Repeat([]byte{0x01}, 32), &waE2E.Message{Conversation: proto.String("x")})
	backend.receive(service, other)

	backend.reveal(service, scheduledRevealEvent(scheduledTestKey))
	expectNoUpsert(t, service, "with a key that does not open the envelope")
	failures := logs.FilterMessage("failed to decrypt scheduled message").All()
	if len(failures) != 1 || failures[0].Level != zapcore.ErrorLevel {
		t.Fatalf("the decrypt failure must be logged as an error, got %v", logs.All())
	}
	if failures[0].ContextMap()["message_id"] != "MSG-0" {
		t.Fatalf("the log must identify the message, got %v", failures[0].ContextMap())
	}
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
		t.Fatal("an envelope that did not open must stay stored")
	}

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "texto"))
	expectRevealed(t, service, "MSG-1", "texto", false)
}

func TestOwnScheduledMessageGoesOutWhenPosted(t *testing.T) {
	backend := newScheduledTestBackend(t)

	before := backend.service()
	backend.receive(before, ownScheduledEnvelopeEvent(t, "OWN-1", "promoção de hoje"))
	expectNoUpsert(t, before, "when the company schedules on the phone")

	after := backend.service()
	backend.post(after, scheduledPostSuccess)
	expectRevealed(t, after, "OWN-1", "promoção de hoje", true)
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("the envelope must be forgotten once delivered")
	}
}

func TestOwnScheduledMessagePostBeforeEnvelope(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.post(service, scheduledPostSuccess)
	expectNoUpsert(t, service, "with the post notice alone")

	backend.receive(service, ownScheduledEnvelopeEvent(t, "OWN-1", "atrasada"))
	expectRevealed(t, service, "OWN-1", "atrasada", true)
}

// C3: a failed attempt is not a verdict.
func TestOwnScheduledMessageNotSentIsKept(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.receive(service, ownScheduledEnvelopeEvent(t, "OWN-1", "saiu na segunda"))
	backend.post(service, "FAILED")
	expectNoUpsert(t, service, "when WhatsApp did not send it")
	if backend.heldCount(t, scheduledTestRevealKeyID) != 1 {
		t.Fatal("a status other than SUCCESS must not delete the message")
	}
	if logs.FilterMessage("own scheduled message was not sent by WhatsApp, keeping it closed").Len() != 1 {
		t.Fatalf("the status must be logged, got %v", logs.All())
	}

	backend.post(service, scheduledPostSuccess)
	expectRevealed(t, service, "OWN-1", "saiu na segunda", true)
}

func TestOwnScheduledMessageCancelled(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.receive(service, ownScheduledEnvelopeEvent(t, "OWN-1", "cancelada"))
	backend.receive(service, unscheduleEvent("OWN-1", types.NewJID("5511888888888", types.DefaultUserServer), true))
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("the cancelled envelope must be deleted")
	}

	backend.post(service, scheduledPostSuccess)
	expectNoUpsert(t, service, "after the cancellation")
}

func TestScheduledMessageKeepsOuterMessageSecret(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()

	secret := bytes.Repeat([]byte{0x09}, 32)
	envelope := scheduledEnvelopeEvent(t, "MSG-1", "com segredo")
	envelope.Message.MessageContextInfo = &waE2E.MessageContextInfo{MessageSecret: secret}
	backend.receive(service, envelope)

	envelopes, err := backend.open().EnvelopesByRevealKey(context.Background(), backend.instanceID, scheduledTestRevealKeyID)
	if err != nil || len(envelopes) != 1 {
		t.Fatalf("expected one held envelope, got %d (err %v)", len(envelopes), err)
	}
	held, err := unmarshalHeldScheduledEvent(envelopes[0].Event)
	if err != nil {
		t.Fatalf("read held event: %v", err)
	}
	if held.Info.ID != "MSG-1" || held.Info.Chat != scheduledTestChat || held.Info.PushName != "Cliente" {
		t.Fatalf("the stored event lost its identity: %+v", held.Info)
	}

	revealed, err := revealScheduledEvent(held, scheduledTestKey, scheduledTestWhen)
	if err != nil {
		t.Fatalf("reveal: %v", err)
	}
	if !bytes.Equal(revealed.Message.GetMessageContextInfo().GetMessageSecret(), secret) {
		t.Fatal("the message secret outside the envelope must follow the revealed message")
	}
}

func TestScheduledEnvelopeIsForwardedWhenItCannotBeStored(t *testing.T) {
	logs := observeScheduledLogs(t)
	store := newMemScheduledStore()
	store.failWith = errors.New("database is down")
	service := &Whatsmiau{
		clients:   xsync.NewMap[string, *whatsmeow.Client](),
		emitter:   make(chan emitter, 4),
		scheduled: newScheduledMessages(store),
	}
	service.scheduled.retryDelay = time.Millisecond
	service.clients.Store("instance-1", &whatsmeow.Client{})
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{
		Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"},
	}}

	service.handleMessageEvent("instance-1", instance, scheduledEnvelopeEvent(t, "MSG-1", "x"), webhookEventMap(instance.Webhook.Events))

	// Losing the message without a trace is worse than the consumer's
	// "scheduled message" notice, so the envelope goes through as before.
	upserts := drainUpserts(t, service)
	if len(upserts) != 1 || upserts[0].Key.Id != "MSG-1" {
		t.Fatalf("the envelope must be forwarded when it cannot be stored, got %+v", upserts)
	}
	if logs.FilterLevelExact(zapcore.ErrorLevel).Len() == 0 {
		t.Fatal("the storage failure must be logged as an error")
	}
}

func TestScheduledEnvelopeNotHeldForIgnoredGroups(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()
	yes := true
	instance := backend.instance()
	instance.GroupsIgnore = &yes

	envelope := scheduledEnvelopeEvent(t, "MSG-1", "grupo")
	envelope.Info.Chat = types.NewJID("120363000000000000", types.GroupServer)
	envelope.Info.IsGroup = true
	service.handleMessageEvent(backend.instanceID, instance, envelope, webhookEventMap(instance.Webhook.Events))

	expectNoUpsert(t, service, "for an ignored group")
	if backend.heldCount(t, scheduledTestRevealKeyID) != 0 {
		t.Fatal("what the consumer would never receive is not worth holding")
	}
}

func TestScheduledMessagesPruneOldRows(t *testing.T) {
	store := newMemScheduledStore()
	sm := newScheduledMessages(store)
	now := scheduledTestWhen
	sm.now = func() time.Time { return now }

	old := now.Add(-scheduledRetention - time.Hour).Unix()
	fresh := now.Add(-15 * 24 * time.Hour).Unix() // past the 14 days WhatsApp allows
	_ = store.PutEnvelope(context.Background(), &scheduledEnvelope{InstanceID: "i", RevealKeyID: "old", MessageID: "1", CreatedAt: old})
	_ = store.PutEnvelope(context.Background(), &scheduledEnvelope{InstanceID: "i", RevealKeyID: "fresh", MessageID: "2", CreatedAt: fresh})
	_ = store.PutKey(context.Background(), &scheduledKey{InstanceID: "i", RevealKeyID: "old", Kind: scheduledKeyReveal, CreatedAt: old})

	sm.prune()

	if len(store.envelopes) != 1 || len(store.keys) != 0 {
		t.Fatalf("only rows older than the retention must go, got %d envelope(s) and %d key(s)", len(store.envelopes), len(store.keys))
	}
	if _, kept := store.envelopes[scheduledFlightKey(&scheduledEnvelope{InstanceID: "i", RevealKeyID: "fresh", MessageID: "2"})]; !kept {
		t.Fatal("a 15 day old envelope must still be held")
	}
}

// The notification as WhatsApp sends it: "st" is a JSON integer and "rk" is
// standard base64.
func TestScheduledRevealNotificationShape(t *testing.T) {
	payload := `{"chat_jid":"5511999999999@s.whatsapp.net","sender_user_jid":"5511999999999@s.whatsapp.net",` +
		`"rkid":"rk-1","rk":"KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=","st":1798569000}`

	var reveal events.ScheduledMessageReveal
	if err := json.Unmarshal([]byte(payload), &reveal); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !bytes.Equal(reveal.RevealKey, scheduledTestKey) || reveal.RevealKeyID != "rk-1" {
		t.Fatalf("key not read: %+v", reveal)
	}
	if reveal.ScheduledTimestamp.Unix() != 1798569000 || reveal.ChatJID != scheduledTestChat {
		t.Fatalf("time or chat not read: %+v", reveal)
	}
}

func TestSQLScheduledStore(t *testing.T) {
	url := os.Getenv("TEST_DB_URL")
	if url == "" {
		t.Skip("TEST_DB_URL not set")
	}
	ctx := context.Background()
	db, dialect, err := openScheduledTestDB(url)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	store, err := newSQLScheduledStore(ctx, db, dialect)
	if err != nil {
		t.Fatalf("create store: %v", err)
	}
	// Creating the tables twice must be harmless: it runs on every start.
	if _, err := newSQLScheduledStore(ctx, db, dialect); err != nil {
		t.Fatalf("create store again: %v", err)
	}

	instanceID := fmt.Sprintf("sql-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM whatsmiau_scheduled_envelopes WHERE instance_id = $1`, instanceID)
		_, _ = db.Exec(`DELETE FROM whatsmiau_scheduled_keys WHERE instance_id = $1`, instanceID)
	})

	envelope := &scheduledEnvelope{
		InstanceID: instanceID, RevealKeyID: "rk", MessageID: "M1", FromMe: true,
		ChatJID: "5511999999999@s.whatsapp.net", SenderJID: "5511999999999@s.whatsapp.net",
		ScheduledAt: 1798569000, RevealKey: scheduledTestKey, Event: []byte(`{"a":1}`), CreatedAt: 100,
	}
	if err := store.PutEnvelope(ctx, envelope); err != nil {
		t.Fatalf("put envelope: %v", err)
	}
	// A repeated delivery without the key must not erase the key already stored.
	replay := *envelope
	replay.RevealKey = nil
	replay.Event = []byte(`{"a":2}`)
	if err := store.PutEnvelope(ctx, &replay); err != nil {
		t.Fatalf("put envelope again: %v", err)
	}

	// Same ids from another sender: a separate envelope, never an overwrite.
	intruder := *envelope
	intruder.SenderJID = "5511777777777@s.whatsapp.net"
	intruder.RevealKey = nil
	intruder.Event = []byte(`{"a":"intruder"}`)
	intruder.CreatedAt = 200
	if err := store.PutEnvelope(ctx, &intruder); err != nil {
		t.Fatalf("put intruder envelope: %v", err)
	}

	byKey, err := store.EnvelopesByRevealKey(ctx, instanceID, "rk")
	if err != nil || len(byKey) != 2 {
		t.Fatalf("by reveal key: %d (err %v)", len(byKey), err)
	}
	if err := store.DeleteEnvelope(ctx, &intruder); err != nil {
		t.Fatalf("delete intruder: %v", err)
	}
	byKey, err = store.EnvelopesByRevealKey(ctx, instanceID, "rk")
	if err != nil || len(byKey) != 1 {
		t.Fatalf("deleting one sender's envelope must keep the other's: %d (err %v)", len(byKey), err)
	}
	got := byKey[0]
	if !got.FromMe || got.ScheduledAt != 1798569000 || !bytes.Equal(got.RevealKey, scheduledTestKey) ||
		string(got.Event) != `{"a":2}` || got.CreatedAt != 100 {
		t.Fatalf("unexpected stored envelope: %+v", got)
	}
	if other, _ := store.EnvelopesByRevealKey(ctx, "another-instance", "rk"); len(other) != 0 {
		t.Fatal("envelopes must be kept per instance")
	}
	if byID, err := store.EnvelopesByMessageID(ctx, instanceID, "M1"); err != nil || len(byID) != 1 {
		t.Fatalf("by message id: %d (err %v)", len(byID), err)
	}

	// The sender leaves the message being stored again out of its own count.
	if n, err := store.CountFromSender(ctx, instanceID, envelope.SenderJID, "M1"); err != nil || n != 0 {
		t.Fatalf("count without the message itself: %d (err %v)", n, err)
	}
	if n, err := store.CountFromSender(ctx, instanceID, envelope.SenderJID, "M2"); err != nil || n != 1 {
		t.Fatalf("count: %d (err %v)", n, err)
	}

	ready := func(now int64) []scheduledRef {
		t.Helper()
		refs, err := store.Ready(ctx, now, scheduledRef{instanceID, ""}, 10)
		if err != nil {
			t.Fatalf("ready: %v", err)
		}
		var own []scheduledRef
		for _, ref := range refs {
			if ref.InstanceID == instanceID {
				own = append(own, ref)
			}
		}
		return own
	}
	if refs := ready(1798569001); len(refs) != 0 {
		t.Fatalf("an own message is not ready before its post notice, got %v", refs)
	}
	theirs := *envelope
	theirs.RevealKeyID, theirs.MessageID, theirs.FromMe = "due", "M3", false
	if err := store.PutEnvelope(ctx, &theirs); err != nil {
		t.Fatalf("put due envelope: %v", err)
	}
	if refs := ready(1798568999); len(refs) != 0 {
		t.Fatalf("nothing is due yet, got %v", refs)
	}
	if refs := ready(1798569000); len(refs) != 1 || refs[0].RevealKeyID != "due" {
		t.Fatalf("the due envelope must be listed, got %v", refs)
	}

	key := &scheduledKey{InstanceID: instanceID, RevealKeyID: "rk", Kind: scheduledKeyReveal, ChatJID: "g", SenderJID: "a",
		RevealKey: scheduledTestKey, ScheduledAt: 5, NotifiedAt: 6, CreatedAt: 100}
	fromAnother := *key
	fromAnother.SenderJID = "b"
	fromAnother.RevealKey = bytes.Repeat([]byte{1}, 32)
	post := &scheduledKey{InstanceID: instanceID, RevealKeyID: "rk", Kind: scheduledKeyPost, CreatedAt: 100}
	for _, k := range []*scheduledKey{key, key, &fromAnother, post} {
		if err := store.PutKey(ctx, k); err != nil {
			t.Fatalf("put key: %v", err)
		}
	}
	keys, err := store.KeysByRevealKey(ctx, instanceID, "rk")
	if err != nil || len(keys) != 3 {
		t.Fatalf("each sender's key and the notice must be kept apart, got %d (err %v)", len(keys), err)
	}
	if keys[0].Kind != scheduledKeyPost || len(keys[0].RevealKey) != 0 ||
		!bytes.Equal(keys[1].RevealKey, scheduledTestKey) || keys[1].ScheduledAt != 5 || keys[1].NotifiedAt != 6 {
		t.Fatalf("unexpected keys: %+v %+v", keys[0], keys[1])
	}
	if refs := ready(0); len(refs) != 1 || refs[0].RevealKeyID != "rk" {
		t.Fatalf("an envelope with a key must be listed, got %v", refs)
	}
	if refs, err := store.Ready(ctx, 1798569000, scheduledRef{instanceID, "due"}, 1); err != nil || len(refs) != 1 || refs[0].RevealKeyID != "rk" {
		t.Fatalf("the page after \"due\" must start at \"rk\", got %v (err %v)", refs, err)
	}

	// The key outlives the envelope while another one may need it.
	second := *envelope
	second.MessageID = "M4"
	if err := store.PutEnvelope(ctx, &second); err != nil {
		t.Fatalf("put second envelope: %v", err)
	}
	if err := store.DeleteDelivered(ctx, &second, key); err != nil {
		t.Fatalf("delete delivered: %v", err)
	}
	if held, err := store.HasEnvelope(ctx, &second); err != nil || held {
		t.Fatalf("delivered envelope still there (err %v)", err)
	}
	if keys, _ := store.KeysByRevealKey(ctx, instanceID, "rk"); len(keys) != 3 {
		t.Fatalf("the key is still needed, %d left", len(keys))
	}
	if held, err := store.HasEnvelope(ctx, envelope); err != nil || !held {
		t.Fatalf("the other envelope must stay (err %v)", err)
	}
	if err := store.DeleteDelivered(ctx, envelope, key); err != nil {
		t.Fatalf("delete delivered: %v", err)
	}
	if keys, _ := store.KeysByRevealKey(ctx, instanceID, "rk"); len(keys) != 2 {
		t.Fatalf("only the used key goes with the last envelope, %d left", len(keys))
	}

	// One lookup never loads an unbounded number of rows.
	if _, err := db.Exec(fmt.Sprintf(`
		WITH RECURSIVE series(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM series WHERE n < %d)
		INSERT INTO whatsmiau_scheduled_envelopes
		SELECT $1, 'many', 'M' || n, 'c', 's', false, 0, NULL, event, 100
		FROM series, whatsmiau_scheduled_envelopes e WHERE e.instance_id = $1 AND e.message_id = 'M3'`,
		scheduledQueryLimit+5), instanceID); err != nil {
		t.Fatalf("fill: %v", err)
	}
	if many, err := store.EnvelopesByRevealKey(ctx, instanceID, "many"); err != nil || len(many) != scheduledQueryLimit {
		t.Fatalf("lookup must stop at %d, got %d (err %v)", scheduledQueryLimit, len(many), err)
	}

	// created_at 100 is far older than any cutoff used in production.
	expired, err := store.DeleteOlderThan(ctx, 101)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if !slices.Contains(expired, scheduledExpired{instanceID, "M3"}) || len(expired) < scheduledQueryLimit+6 {
		t.Fatalf("every envelope pruned must be returned, got %d", len(expired))
	}
	if left, _ := store.EnvelopesByRevealKey(ctx, instanceID, "rk"); len(left) != 0 {
		t.Fatal("old envelope must be pruned")
	}
	if left, _ := store.KeysByRevealKey(ctx, instanceID, "rk"); len(left) != 0 {
		t.Fatal("old key must be pruned")
	}
}

// The message id and the reveal key id are chosen by the sender. Another member
// of the group repeating them must neither replace the real envelope nor have
// its own content opened with the key of the real message.
func TestScheduledEnvelopeFromAnotherSenderCannotHijack(t *testing.T) {
	logs := observeScheduledLogs(t)
	backend := newScheduledTestBackend(t)
	service := backend.service()

	group := types.NewJID("120363000000000000", types.GroupServer)
	alice := types.NewJID("5511999999999", types.DefaultUserServer)
	mallory := types.NewJID("5511777777777", types.DefaultUserServer)

	real := scheduledEnvelopeEvent(t, "MSG-1", "mensagem da Alice")
	real.Info.Chat, real.Info.Sender, real.Info.IsGroup = group, alice, true
	backend.receive(service, real)

	// Mallory even seals with the right key, as if it had leaked.
	forged := scheduledEnvelopeEvent(t, "MSG-1", "mensagem forjada")
	forged.Info.Chat, forged.Info.Sender, forged.Info.IsGroup = group, mallory, true
	backend.receive(service, forged)

	if backend.heldCount(t, scheduledTestRevealKeyID) != 2 {
		t.Fatal("the forged envelope must not replace the real one")
	}

	reveal := scheduledRevealEvent(scheduledTestKey)
	reveal.ChatJID, reveal.SenderJID = group, alice
	backend.reveal(service, reveal)

	upserts := drainUpserts(t, service)
	if len(upserts) != 1 || upserts[0].Message == nil || upserts[0].Message.Conversation != "mensagem da Alice" {
		t.Fatalf("only the real message may be revealed, got %+v", upserts)
	}
	if logs.FilterMessage("scheduled message key is for another sender or chat, envelope left closed").Len() != 1 {
		t.Fatalf("the refused envelope must be logged, got %v", logs.All())
	}

	// The same key announced for another group opens nothing here.
	elsewhere := scheduledRevealEvent(scheduledTestKey)
	elsewhere.ChatJID, elsewhere.SenderJID = types.NewJID("120363111111111111", types.GroupServer), mallory
	backend.reveal(service, elsewhere)
	expectNoUpsert(t, service, "for a key announced in another chat")
}

// Key first, then an envelope from somebody else reusing the key id: the stored
// key belongs to the sender the notification named.
func TestScheduledEarlyKeyIsNotUsedForAnotherSender(t *testing.T) {
	backend := newScheduledTestBackend(t)
	service := backend.service()

	backend.reveal(service, scheduledRevealEvent(scheduledTestKey)) // key for scheduledTestChat

	forged := scheduledEnvelopeEvent(t, "MSG-9", "forjada")
	forged.Info.Chat = types.NewJID("5511777777777", types.DefaultUserServer)
	forged.Info.Sender = forged.Info.Chat
	backend.receive(service, forged)
	expectNoUpsert(t, service, "for an envelope of another sender")

	backend.receive(service, scheduledEnvelopeEvent(t, "MSG-1", "a verdadeira"))
	expectRevealed(t, service, "MSG-1", "a verdadeira", false)
}

func TestScheduledPartiesConflict(t *testing.T) {
	pn := types.NewJID("5511999999999", types.DefaultUserServer)
	otherPN := types.NewJID("5511777777777", types.DefaultUserServer)
	lid := types.NewJID("123456789", types.HiddenUserServer)

	if scheduledPartiesConflict([]types.JID{pn, lid}, []types.JID{lid}) {
		t.Fatal("a shared address is the same account")
	}
	if !scheduledPartiesConflict([]types.JID{pn}, []types.JID{otherPN}) {
		t.Fatal("two different phone numbers are different accounts")
	}
	// No mapping between the two: unknown, and the message must not be lost.
	if scheduledPartiesConflict([]types.JID{pn}, []types.JID{lid}) {
		t.Fatal("a phone number and an unmapped LID prove nothing")
	}
}
