package whatsmiau

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lib/pq"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/verbeux-ai/whatsmiau/models"
)

// Messages scheduled inside WhatsApp (#2161 do Zapeada).
//
// When somebody schedules a message, the device receives it right away as a
// conditionalRevealMessage: an encrypted envelope nobody can read yet. The
// content only becomes readable at the scheduled time:
//
//   - scheduled by somebody else: a ScheduledMessageReveal notification brings
//     the key;
//   - scheduled by this account on the phone: the envelope already carries the
//     key, and a ScheduledMessagePost notification says the message was sent.
//
// The envelope is therefore held here instead of going to the webhook, and the
// consumer gets one ordinary messages.upsert, with the original message id and
// the scheduled time, when the message is really delivered.
//
// WhatsApp sends each half once and considers it received as soon as it is
// read from the socket, so there is a single path for both, whatever the order
// they arrive in: write the half down, then deliver whatever has become
// complete (deliverReadyScheduled), and forget both halves together only when
// the webhook took the message. sweepScheduled goes through the same delivery
// on start and periodically, picking up what an earlier attempt left behind.

const (
	// WhatsApp lets a message be scheduled up to 14 days ahead.
	scheduledRetention    = 30 * 24 * time.Hour
	scheduledPruneEvery   = 6 * time.Hour
	scheduledStoreTimeout = 10 * time.Second
	scheduledOpenTimeout  = 30 * time.Second
	scheduledPostSuccess  = "SUCCESS"
	scheduledRevealKeyLen = 32
	scheduledIVLen        = 12

	scheduledPersistAttempts = 3
	scheduledPersistDelay    = 500 * time.Millisecond

	scheduledSweepEvery  = time.Minute
	scheduledReopenEvery = 15 * time.Second
	scheduledSweepPage   = 500
	scheduledRetryFirst  = time.Minute
	scheduledRetryMax    = time.Hour

	// Each attempt downloads the media again. With the delays above, a webhook
	// that refuses the content itself is given about two hours to be fixed.
	scheduledMaxRefusals = 8

	scheduledLoggedIDs = 50 // per log line

	// Nobody schedules this many messages to one contact or group; past it the
	// envelopes are forwarded unread instead of filling the database.
	scheduledMaxPerSender = 500
)

var errScheduledStoreNotReady = errors.New("scheduled message tables are not available yet")

type scheduledMessages struct {
	now        func() time.Time
	open       func(ctx context.Context) (scheduledStore, error)
	online     func(client *whatsmeow.Client) bool
	retryDelay time.Duration // between attempts to write to the database

	// mu guards the fields below and is never held during a database or network
	// call, so a slow instance does not eat the deadline of the others. The two
	// halves need no lock between them: each is stored before looking for the
	// other, so whoever stores last sees both.
	mu    sync.Mutex
	store scheduledStore // nil while the tables could not be created
	// inFlight holds envelopes being delivered (or cancelled), so that a
	// repeated notification does not deliver the same message twice.
	inFlight map[string]struct{}
	// delivered holds envelopes the webhook took but that could not be deleted:
	// only the deletion is repeated.
	delivered map[string]struct{}
	// retries spaces out the envelopes the sweep cannot deliver.
	retries map[string]scheduledRetry
	// unsaved holds keys the database refused; saveUnsavedKeys tries them again.
	unsaved   []*scheduledKey
	lastPrune time.Time
}

type scheduledRetry struct {
	delay    time.Duration
	at       time.Time
	refusals int // times the webhook refused the content
}

func newScheduledMessages(store scheduledStore) *scheduledMessages {
	return &scheduledMessages{
		store:      store,
		now:        time.Now,
		online:     (*whatsmeow.Client).IsLoggedIn,
		retryDelay: scheduledPersistDelay,
		inFlight:   make(map[string]struct{}),
		delivered:  make(map[string]struct{}),
		retries:    make(map[string]scheduledRetry),
	}
}

// openScheduledMessages creates the tables, or leaves it to be tried again in
// the background (runScheduledMaintenance). Until they exist the envelopes keep
// going to the webhook as they did before, so the consumer at least knows a
// scheduled message exists, and the keys wait in memory.
func openScheduledMessages(db *sql.DB, dialect string) *scheduledMessages {
	sm := newScheduledMessages(nil)
	sm.open = func(ctx context.Context) (scheduledStore, error) {
		store, err := newSQLScheduledStore(ctx, db, dialect)
		if err != nil {
			return nil, err
		}
		return store, nil
	}
	sm.ensureOpen()
	return sm
}

// ensureOpen tells whether the store can be used, creating the tables if they
// are still missing.
func (sm *scheduledMessages) ensureOpen() bool {
	if sm.currentStore() != nil {
		return true
	}
	if sm.open == nil {
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), scheduledOpenTimeout)
	defer cancel()
	store, err := sm.open(ctx)
	if err != nil {
		zap.L().Error("scheduled message tables unavailable, envelopes are forwarded unread until they can be created", zap.Error(err))
		return false
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.store = store
	return true
}

func (sm *scheduledMessages) currentStore() scheduledStore {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.store
}

// withStore runs one database operation under its own deadline.
func (sm *scheduledMessages) withStore(operation func(ctx context.Context, store scheduledStore) error) error {
	store := sm.currentStore()
	if store == nil {
		return errScheduledStoreNotReady
	}
	ctx, cancel := context.WithTimeout(context.Background(), scheduledStoreTimeout)
	defer cancel()
	return operation(ctx, store)
}

// persist is withStore for the writes that lose a message when they fail.
func (sm *scheduledMessages) persist(operation func(ctx context.Context, store scheduledStore) error) error {
	delay := sm.retryDelay
	for attempt := 1; ; attempt++ {
		err := sm.withStore(operation)
		if err == nil || errors.Is(err, errScheduledStoreNotReady) || attempt == scheduledPersistAttempts {
			return err
		}
		time.Sleep(delay)
		delay *= 2
	}
}

// saveKey stores the key, or keeps it in memory for saveUnsavedKeys.
func (sm *scheduledMessages) saveKey(key *scheduledKey) error {
	err := sm.persist(func(ctx context.Context, store scheduledStore) error { return store.PutKey(ctx, key) })
	if err != nil {
		sm.mu.Lock()
		defer sm.mu.Unlock()
		sm.unsaved = append(sm.unsaved, key)
	}
	return err
}

// saveUnsavedKeys tries again the keys that only live in memory. A key the
// database refuses does not hold the ones after it.
func (sm *scheduledMessages) saveUnsavedKeys() {
	defer recoverScheduled("")
	if sm.currentStore() == nil {
		return
	}
	sm.mu.Lock()
	pending := sm.unsaved
	sm.unsaved = nil
	sm.mu.Unlock()

	expired := sm.now().Add(-scheduledRetention).Unix()
	var failed []*scheduledKey
	var lastErr error
	for i, key := range pending {
		if key.CreatedAt < expired {
			zap.L().Error("scheduled message key could never be stored, discarding it",
				append(scheduledFields(key.InstanceID, key.RevealKeyID, nil),
					zap.String("kind", key.Kind), zap.String("chat", key.ChatJID))...)
			continue
		}
		err := sm.withStore(func(ctx context.Context, store scheduledStore) error { return store.PutKey(ctx, key) })
		if err == nil {
			continue
		}
		lastErr = err
		if scheduledStoreUnreachable(err) {
			// The one that failed goes last, in case the timeout is its own.
			failed = append(append(failed, pending[i+1:]...), key)
			break
		}
		failed = append(failed, key)
	}
	if len(failed) == 0 {
		return
	}

	zap.L().Error("scheduled message keys still cannot be stored, keeping them in memory",
		zap.Int("keys", len(failed)), zap.Error(lastErr))
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.unsaved = append(sm.unsaved, failed...)
}

// scheduledStoreUnreachable tells a database that cannot be used now, where the
// next write would fail too, from one that refused this particular write.
func scheduledStoreUnreachable(err error) bool {
	for _, target := range []error{
		errScheduledStoreNotReady, context.DeadlineExceeded, context.Canceled,
		driver.ErrBadConn, sql.ErrConnDone, io.EOF, io.ErrUnexpectedEOF,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		switch pqErr.Code.Class() {
		case "08", "53", "57": // connection, out of resources, shutdown or canceled
			return true
		}
	}
	return false
}

// reserve makes the caller the only one handling the envelope.
func (sm *scheduledMessages) reserve(flightKey string) bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if _, busy := sm.inFlight[flightKey]; busy {
		return false
	}
	sm.inFlight[flightKey] = struct{}{}
	return true
}

func (sm *scheduledMessages) release(flightKey string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	delete(sm.inFlight, flightKey)
}

func (sm *scheduledMessages) wasDelivered(flightKey string) bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	_, ok := sm.delivered[flightKey]
	return ok
}

func (sm *scheduledMessages) postpone(flightKey string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	retry := sm.retries[flightKey]
	retry.delay = min(max(retry.delay*2, scheduledRetryFirst), scheduledRetryMax)
	retry.at = sm.now().Add(retry.delay)
	sm.retries[flightKey] = retry
}

// webhookRefusedContent tells the answers that sending the same message again
// does not change. The others (401, 404, 429...) are fixed on the other side.
func webhookRefusedContent(status int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// refuse counts one more refusal of the content and tells whether it was the
// last attempt. The envelope then stays stored, untouched by the sweep, until
// it is pruned; the count is in memory, so a restart gives it new attempts.
func (sm *scheduledMessages) refuse(flightKey string) (gaveUp bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	retry := sm.retries[flightKey]
	retry.refusals++
	gaveUp = retry.refusals >= scheduledMaxRefusals
	if gaveUp {
		retry.at = sm.now().Add(scheduledRetention)
	}
	sm.retries[flightKey] = retry
	return gaveUp
}

func (sm *scheduledMessages) postponed(flightKey string) bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.now().Before(sm.retries[flightKey].at)
}

// heldScheduledEvent is what is needed to rebuild the event after a restart.
type heldScheduledEvent struct {
	Info                  types.MessageInfo `json:"info"`
	Message               []byte            `json:"message"` // waE2E.Message holding the envelope
	IsEphemeral           bool              `json:"isEphemeral,omitempty"`
	IsViewOnce            bool              `json:"isViewOnce,omitempty"`
	IsViewOnceV2          bool              `json:"isViewOnceV2,omitempty"`
	IsViewOnceV2Extension bool              `json:"isViewOnceV2Extension,omitempty"`
}

func isScheduledEnvelope(message *waE2E.Message) bool {
	envelope := message.GetConditionalRevealMessage()
	return envelope != nil &&
		envelope.GetConditionalRevealMessageType() == waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE
}

func marshalHeldScheduledEvent(e *events.Message) ([]byte, error) {
	message, err := proto.Marshal(e.Message)
	if err != nil {
		return nil, err
	}

	info := e.Info
	info.VerifiedName = nil // protobuf inside; not needed to deliver the message
	return json.Marshal(&heldScheduledEvent{
		Info:                  info,
		Message:               message,
		IsEphemeral:           e.IsEphemeral,
		IsViewOnce:            e.IsViewOnce,
		IsViewOnceV2:          e.IsViewOnceV2,
		IsViewOnceV2Extension: e.IsViewOnceV2Extension,
	})
}

func unmarshalHeldScheduledEvent(data []byte) (*events.Message, error) {
	var held heldScheduledEvent
	if err := json.Unmarshal(data, &held); err != nil {
		return nil, err
	}

	message := &waE2E.Message{}
	if err := proto.Unmarshal(held.Message, message); err != nil {
		return nil, err
	}

	return &events.Message{
		Info:                  held.Info,
		Message:               message,
		IsEphemeral:           held.IsEphemeral,
		IsViewOnce:            held.IsViewOnce,
		IsViewOnceV2:          held.IsViewOnceV2,
		IsViewOnceV2Extension: held.IsViewOnceV2Extension,
	}, nil
}

// revealScheduledEvent opens the envelope and returns the event the sender
// would have produced by sending the message at the scheduled time.
func revealScheduledEvent(held *events.Message, revealKey []byte, scheduledAt time.Time) (*events.Message, error) {
	inner, err := whatsmeow.DecryptConditionalRevealMessage(held.Message.GetConditionalRevealMessage(), revealKey)
	if err != nil {
		return nil, err
	}

	revealed := &events.Message{Info: held.Info, RawMessage: inner}
	revealed.UnwrapRaw()
	if revealed.Message.GetConditionalRevealMessage() != nil {
		return nil, errors.New("scheduled message holds another envelope")
	}
	if revealed.Message.GetProtocolMessage() != nil {
		// Only content is scheduled: a deletion or an edit in here is forged.
		return nil, errors.New("scheduled message holds a protocol message")
	}

	revealed.IsEphemeral = revealed.IsEphemeral || held.IsEphemeral
	revealed.IsViewOnce = revealed.IsViewOnce || held.IsViewOnce
	revealed.IsViewOnceV2 = revealed.IsViewOnceV2 || held.IsViewOnceV2
	revealed.IsViewOnceV2Extension = revealed.IsViewOnceV2Extension || held.IsViewOnceV2Extension

	// The message secret (needed later to read edits and poll votes) may travel
	// outside the envelope.
	if outer := held.Message.GetMessageContextInfo(); outer != nil {
		if revealed.Message.MessageContextInfo == nil {
			revealed.Message.MessageContextInfo = outer
		} else if len(revealed.Message.MessageContextInfo.GetMessageSecret()) == 0 {
			revealed.Message.MessageContextInfo.MessageSecret = outer.GetMessageSecret()
		}
	}

	if !scheduledAt.IsZero() {
		revealed.Info.Timestamp = scheduledAt
	}
	revealed.Info.MsgMetaInfo.ScheduledMessage = nil
	return revealed, nil
}

func scheduledUnix(t time.Time) int64 {
	if t.IsZero() || t.Unix() <= 0 {
		return 0
	}
	return t.Unix()
}

func scheduledTime(unix int64) time.Time {
	if unix <= 0 {
		return time.Time{}
	}
	return time.Unix(unix, 0)
}

func firstScheduledTime(candidates ...time.Time) time.Time {
	for _, candidate := range candidates {
		if scheduledUnix(candidate) > 0 {
			return candidate
		}
	}
	return time.Time{}
}

func scheduledFlightKey(envelope *scheduledEnvelope) string {
	return envelope.InstanceID + "\x00" + envelope.RevealKeyID + "\x00" + envelope.MessageID +
		"\x00" + envelope.ChatJID + "\x00" + envelope.SenderJID
}

func scheduledFields(id, revealKeyID string, info *types.MessageInfo) []zap.Field {
	fields := []zap.Field{zap.String("instance", id), zap.String("reveal_key_id", revealKeyID)}
	if info != nil {
		fields = append(fields,
			zap.String("message_id", info.ID),
			zap.String("chat", info.Chat.String()),
			zap.Bool("from_me", info.IsFromMe))
	}
	return fields
}

// sameScheduledSender tells whether a cancellation comes from whoever scheduled
// the message. The same person may show up by phone number in one event and by
// LID in the other.
func sameScheduledSender(held, cancel *types.MessageInfo) bool {
	if held.IsFromMe || cancel.IsFromMe {
		return held.IsFromMe && cancel.IsFromMe
	}
	if held.Chat.ToNonAD() != cancel.Chat.ToNonAD() && (held.IsGroup || cancel.IsGroup) {
		return false
	}

	for _, a := range []types.JID{held.Sender.ToNonAD(), held.SenderAlt.ToNonAD()} {
		if a.IsEmpty() {
			continue
		}
		for _, b := range []types.JID{cancel.Sender.ToNonAD(), cancel.SenderAlt.ToNonAD()} {
			if a == b {
				return true
			}
		}
	}
	return false
}

// scheduledPartiesConflict tells whether two sets of addresses certainly name
// different accounts: none in common, and at least one pair of the same kind
// (both phone numbers, or both LIDs) to compare. A phone number against a LID
// with no known mapping proves nothing, and is not a conflict.
func scheduledPartiesConflict(a, b []types.JID) bool {
	comparable := false
	for _, x := range a {
		x = x.ToNonAD()
		if x.IsEmpty() {
			continue
		}
		for _, y := range b {
			y = y.ToNonAD()
			if y.IsEmpty() {
				continue
			}
			if x == y {
				return false
			}
			if x.Server == y.Server {
				comparable = true
			}
		}
	}
	return comparable
}

// scheduledAddresses returns the address plus its phone/LID counterpart, when
// the device knows it.
func (s *Whatsmiau) scheduledAddresses(id string, jids ...types.JID) []types.JID {
	out := make([]types.JID, 0, len(jids)*2)
	var store interface {
		GetAltJID(ctx context.Context, jid types.JID) (types.JID, error)
	}
	if s.clients != nil {
		if client, ok := s.clients.Load(id); ok && client != nil && client.Store != nil && client.Store.LIDs != nil {
			store = client.Store
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), scheduledStoreTimeout)
	defer cancel()
	for _, jid := range jids {
		jid = jid.ToNonAD()
		if jid.IsEmpty() {
			continue
		}
		out = append(out, jid)
		if store == nil || jid.Server == types.GroupServer {
			continue
		}
		if alt, err := store.GetAltJID(ctx, jid); err == nil && !alt.IsEmpty() {
			out = append(out, alt.ToNonAD())
		}
	}
	return out
}

func scheduledSharesAddress(a, b []types.JID) bool {
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

// openedEnvelope is a stored envelope while its key is looked for.
type openedEnvelope struct {
	*scheduledEnvelope
	flightKey string
	event     *events.Message
	addresses []types.JID // of the sender
	attempted bool
	ready     bool
}

// keyBelongsToEnvelope refuses a key that the notification attributes to
// another chat or another sender. The reveal key id is chosen by the sender of
// the envelope, so an envelope reusing the id of somebody else's message must
// not be opened, and delivered under its own sender, with that message's key.
func keyBelongsToEnvelope(held *openedEnvelope, keyChat types.JID, keySender []types.JID) bool {
	info := &held.event.Info
	keyChat = keyChat.ToNonAD()
	if !keyChat.IsEmpty() && (keyChat.Server == types.GroupServer || info.IsGroup || info.Chat.Server == types.GroupServer) &&
		keyChat != info.Chat.ToNonAD() {
		return false
	}
	return info.IsFromMe || !scheduledPartiesConflict(held.addresses, keySender)
}

func scheduledParseJID(raw string) types.JID {
	if raw == "" {
		return types.EmptyJID
	}
	jid, err := types.ParseJID(raw)
	if err != nil {
		return types.EmptyJID
	}
	return jid
}

// readyScheduledMessage is an envelope already opened. key is what opened it,
// or nil when the envelope came with its key and was simply due.
type readyScheduledMessage struct {
	envelope  *scheduledEnvelope
	flightKey string
	key       *scheduledKey
	event     *events.Message
}

// openReadyEnvelopes pairs the envelopes with the keys that share their reveal
// key id and returns the ones that can be delivered now. The others stay
// stored. quiet envelopes are the ones the sweep already reported and is not to
// try yet.
func (s *Whatsmiau) openReadyEnvelopes(id string, envelopes []*scheduledEnvelope, keys []*scheduledKey, quiet func(flightKey string) bool) []readyScheduledMessage {
	sm := s.scheduled
	fieldsOf := func(envelope *scheduledEnvelope) []zap.Field {
		return []zap.Field{
			zap.String("instance", id),
			zap.String("reveal_key_id", envelope.RevealKeyID),
			zap.String("message_id", envelope.MessageID),
			zap.String("chat", envelope.ChatJID),
			zap.String("sender", envelope.SenderJID),
		}
	}

	held := make([]*openedEnvelope, 0, len(envelopes))
	for _, envelope := range envelopes {
		flightKey := scheduledFlightKey(envelope)
		event, err := unmarshalHeldScheduledEvent(envelope.Event)
		if err != nil {
			if !quiet(flightKey) {
				zap.L().Error("failed to read stored scheduled message", append(fieldsOf(envelope), zap.Error(err))...)
				sm.postpone(flightKey)
			}
			continue
		}
		held = append(held, &openedEnvelope{
			scheduledEnvelope: envelope,
			flightKey:         flightKey,
			event:             event,
			addresses:         s.scheduledAddresses(id, event.Info.Sender, event.Info.SenderAlt),
		})
	}

	var ready []readyScheduledMessage
	open := func(envelope *openedEnvelope, key *scheduledKey, revealKey []byte, scheduledAt time.Time) {
		if envelope.ready || quiet(envelope.flightKey) {
			return
		}
		envelope.attempted = true
		revealed, err := revealScheduledEvent(envelope.event, revealKey, scheduledAt)
		if err != nil {
			zap.L().Error("failed to decrypt scheduled message", append(fieldsOf(envelope.scheduledEnvelope), zap.Error(err))...)
			return
		}
		envelope.ready = true
		ready = append(ready, readyScheduledMessage{
			envelope: envelope.scheduledEnvelope, flightKey: envelope.flightKey, key: key, event: revealed,
		})
	}

	for _, key := range keys {
		sender := s.scheduledAddresses(id, scheduledParseJID(key.SenderJID))
		var candidates, proven []*openedEnvelope
		for _, envelope := range held {
			if key.Kind == scheduledKeyPost && !envelope.FromMe {
				continue
			}
			if !keyBelongsToEnvelope(envelope, scheduledParseJID(key.ChatJID), sender) {
				if !quiet(envelope.flightKey) {
					envelope.attempted = true
					zap.L().Warn("scheduled message key is for another sender or chat, envelope left closed",
						append(fieldsOf(envelope.scheduledEnvelope), zap.String("key_sender", key.SenderJID))...)
				}
				continue
			}
			candidates = append(candidates, envelope)
			if scheduledSharesAddress(envelope.addresses, sender) {
				proven = append(proven, envelope)
			}
		}
		// An envelope whose sender merely could not be told apart from the
		// owner of the key gives way to one that certainly is theirs.
		if len(proven) > 0 {
			candidates = proven
		}

		for _, envelope := range candidates {
			if key.Kind != scheduledKeyPost {
				open(envelope, key, key.RevealKey, firstScheduledTime(
					scheduledTime(key.ScheduledAt), scheduledTime(envelope.ScheduledAt), scheduledTime(key.NotifiedAt), sm.now()))
				continue
			}
			if len(envelope.RevealKey) == scheduledRevealKeyLen {
				open(envelope, key, envelope.RevealKey, firstScheduledTime(
					scheduledTime(envelope.ScheduledAt), scheduledTime(key.NotifiedAt), sm.now()))
			} else if !quiet(envelope.flightKey) {
				envelope.attempted = true
				zap.L().Warn("own scheduled message was sent but its envelope came without a key, still waiting for one",
					fieldsOf(envelope.scheduledEnvelope)...)
			}
		}
	}

	now := sm.now().Unix()
	for _, envelope := range held {
		// Somebody else's message that came with its key needs no notification.
		if !envelope.FromMe && len(envelope.RevealKey) == scheduledRevealKeyLen &&
			envelope.ScheduledAt > 0 && envelope.ScheduledAt <= now {
			open(envelope, nil, envelope.RevealKey, scheduledTime(envelope.ScheduledAt))
		}
		if envelope.attempted && !envelope.ready {
			sm.postpone(envelope.flightKey)
		}
	}
	return ready
}

// deliverReadyScheduled delivers the envelopes with this reveal key id that can
// already be opened. A sweep skips the ones that failed a short while ago; a
// half that has just arrived is reason enough to try them again.
func (s *Whatsmiau) deliverReadyScheduled(id string, instance *models.Instance, eventMap map[webhookConfigEvent]bool, revealKeyID string, sweep bool) {
	sm := s.scheduled
	fields := scheduledFields(id, revealKeyID, nil)

	var envelopes []*scheduledEnvelope
	var keys []*scheduledKey
	err := sm.withStore(func(ctx context.Context, store scheduledStore) (err error) {
		if envelopes, err = store.EnvelopesByRevealKey(ctx, id, revealKeyID); err != nil {
			return err
		}
		keys, err = store.KeysByRevealKey(ctx, id, revealKeyID)
		return err
	})
	if err != nil {
		zap.L().Error("failed to load scheduled message and its key, will try again", append(fields, zap.Error(err))...)
		return
	}
	if len(envelopes) == 0 {
		if len(keys) > 0 {
			zap.L().Warn("scheduled message key arrived without its envelope, keeping the key",
				append(fields, zap.String("kind", keys[0].Kind))...)
		}
		return
	}

	quiet := func(flightKey string) bool { return sweep && sm.postponed(flightKey) }
	for _, item := range s.openReadyEnvelopes(id, envelopes, keys, quiet) {
		s.deliverScheduled(id, instance, eventMap, item)
	}
}

// deliverScheduled sends a revealed message through the normal message path.
// Envelope and key are only forgotten when the webhook answers for the message
// (or the persistent retry queue takes it), so whatever goes wrong before that,
// including a restart, repeats the delivery instead of losing the message. The
// consumer deduplicates by message id.
func (s *Whatsmiau) deliverScheduled(id string, instance *models.Instance, eventMap map[webhookConfigEvent]bool, item readyScheduledMessage) {
	sm := s.scheduled
	fields := scheduledFields(id, item.envelope.RevealKeyID, &item.event.Info)

	if !sm.reserve(item.flightKey) {
		return
	}
	if sm.wasDelivered(item.flightKey) {
		sm.finish(item, true, 0)
		return
	}

	// It may have been delivered or cancelled between the lookup and the
	// reservation.
	held := false
	err := sm.withStore(func(ctx context.Context, store scheduledStore) (err error) {
		held, err = store.HasEnvelope(ctx, item.envelope)
		return err
	})
	if err != nil {
		zap.L().Error("failed to load scheduled message and its key, will try again", append(fields, zap.Error(err))...)
	}
	if err != nil || !held {
		sm.release(item.flightKey)
		return
	}

	emitted := false
	defer func() {
		if !emitted { // not sent, or a panic on the way
			zap.L().Warn("scheduled message revealed but not sent to the webhook, keeping it", fields...)
			sm.finish(item, false, 0)
		}
	}()

	zap.L().Info("scheduled message revealed, delivering it",
		append(fields, zap.Time("scheduled_at", item.event.Info.Timestamp))...)
	s.rememberScheduledSecret(id, item.event)
	emitted = s.emitMessageEvent(id, instance, item.event, eventMap, func(delivered bool, status int) {
		if !delivered {
			zap.L().Error("webhook did not take the scheduled message, keeping it", append(fields, zap.Int("status", status))...)
		}
		sm.finish(item, delivered, status)
	})
}

// finish ends the delivery of a reserved envelope. status is what the webhook
// answered, 0 when it was not reached.
func (sm *scheduledMessages) finish(item readyScheduledMessage, delivered bool, status int) {
	defer sm.release(item.flightKey)
	if !delivered {
		sm.postpone(item.flightKey)
		if webhookRefusedContent(status) && sm.refuse(item.flightKey) {
			zap.L().Error("webhook keeps refusing the scheduled message, giving up on it",
				append(scheduledFields(item.envelope.InstanceID, item.envelope.RevealKeyID, &item.event.Info),
					zap.Int("status", status), zap.Int("attempts", scheduledMaxRefusals))...)
		}
		return
	}

	err := sm.persist(func(ctx context.Context, store scheduledStore) error {
		return store.DeleteDelivered(ctx, item.envelope, item.key)
	})
	if err != nil {
		zap.L().Warn("failed to delete delivered scheduled message",
			append(scheduledFields(item.envelope.InstanceID, item.envelope.RevealKeyID, &item.event.Info), zap.Error(err))...)
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()
	if err != nil {
		sm.delivered[item.flightKey] = struct{}{}
		return
	}
	delete(sm.delivered, item.flightKey)
	delete(sm.retries, item.flightKey)
}

// rememberScheduledSecret stores a message secret that only existed inside the
// envelope; whatsmeow could not see it when the envelope arrived.
func (s *Whatsmiau) rememberScheduledSecret(id string, e *events.Message) {
	secret := e.Message.GetMessageContextInfo().GetMessageSecret()
	if len(secret) == 0 || s.clients == nil {
		return
	}
	client, ok := s.clients.Load(id)
	if !ok || client == nil || client.Store == nil || client.Store.MsgSecrets == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), scheduledStoreTimeout)
	defer cancel()
	if err := client.Store.MsgSecrets.PutMessageSecret(ctx, e.Info.Chat, e.Info.Sender, e.Info.ID, secret); err != nil {
		zap.L().Warn("failed to store scheduled message secret",
			zap.String("instance", id), zap.String("message_id", e.Info.ID), zap.Error(err))
	}
}

// holdScheduledEnvelope keeps the envelope until its key arrives. It returns
// held=true when the event must not go to the webhook now; the message is
// delivered on its own when it can be opened, which may be right away. When the
// envelope cannot be kept, the event follows the normal path (the consumer then
// shows its "scheduled message" notice instead of nothing).
func (s *Whatsmiau) holdScheduledEnvelope(id string, instance *models.Instance, e *events.Message, eventMap map[webhookConfigEvent]bool) (held bool) {
	envelope := e.Message.GetConditionalRevealMessage()
	revealKeyID := envelope.GetRevealKeyID()
	fields := scheduledFields(id, revealKeyID, &e.Info)

	sm := s.scheduled
	if sm == nil {
		zap.L().Error("scheduled messages are not set up, forwarding the envelope unread", fields...)
		return false
	}

	if revealKeyID == "" || len(envelope.GetEncPayload()) == 0 || len(envelope.GetEncIV()) != scheduledIVLen {
		zap.L().Error("scheduled message envelope is malformed, forwarding it unread", fields...)
		return false
	}

	var inlineKey []byte
	var scheduledAt time.Time
	if meta := e.Info.MsgMetaInfo.ScheduledMessage; meta != nil && meta.RevealKeyID == revealKeyID {
		scheduledAt = meta.ScheduledTimestamp
		if len(meta.RevealKey) == scheduledRevealKeyLen {
			inlineKey = meta.RevealKey
		}
	}

	sender := e.Info.Sender.ToNonAD().String()
	fromSender := 0
	event, err := marshalHeldScheduledEvent(e)
	if err == nil {
		err = sm.persist(func(ctx context.Context, store scheduledStore) (err error) {
			if fromSender, err = store.CountFromSender(ctx, id, sender, e.Info.ID); err != nil || fromSender >= scheduledMaxPerSender {
				return err
			}
			return store.PutEnvelope(ctx, &scheduledEnvelope{
				InstanceID:  id,
				RevealKeyID: revealKeyID,
				MessageID:   e.Info.ID,
				ChatJID:     e.Info.Chat.ToNonAD().String(),
				SenderJID:   sender,
				FromMe:      e.Info.IsFromMe,
				ScheduledAt: scheduledUnix(scheduledAt),
				RevealKey:   inlineKey,
				Event:       event,
				CreatedAt:   sm.now().Unix(),
			})
		})
	}
	if err != nil {
		zap.L().Error("failed to store scheduled message envelope, forwarding it unread",
			append(fields, zap.Error(err))...)
		return false
	}
	if fromSender >= scheduledMaxPerSender {
		zap.L().Warn("too many scheduled messages held for this sender, forwarding the envelope unread",
			append(fields, zap.String("sender", sender), zap.Int("held", fromSender))...)
		return false
	}

	zap.L().Info("scheduled message held until its scheduled time",
		append(fields, zap.Time("scheduled_at", scheduledAt), zap.Bool("has_key", inlineKey != nil))...)

	// Its key may have arrived first.
	s.deliverReadyScheduled(id, instance, eventMap, revealKeyID, false)
	return true
}

// recordScheduledNotice writes down the key, or the post notice, before
// anything else is done with it: WhatsApp does not send it again. It returns
// the reveal key id to deliver, or false when there is nothing to do.
func (s *Whatsmiau) recordScheduledNotice(id string, evt any) (revealKeyID string, ok bool) {
	var key *scheduledKey
	switch e := evt.(type) {
	case *events.ScheduledMessageReveal:
		key = &scheduledKey{
			RevealKeyID: e.RevealKeyID,
			Kind:        scheduledKeyReveal,
			ChatJID:     e.ChatJID.ToNonAD().String(),
			SenderJID:   e.SenderJID.ToNonAD().String(),
			RevealKey:   e.RevealKey,
			ScheduledAt: scheduledUnix(e.ScheduledTimestamp.Time),
			NotifiedAt:  scheduledUnix(e.Mex.Timestamp),
		}
	case *events.ScheduledMessagePost:
		if e.Status != scheduledPostSuccess {
			// Not a verdict: a success may still follow, and if none does the
			// envelope simply never opens.
			zap.L().Warn("own scheduled message was not sent by WhatsApp, keeping it closed",
				append(scheduledFields(id, e.RevealKeyID, nil),
					zap.String("chat", e.ChatJID.String()), zap.String("status", e.Status))...)
			return "", false
		}
		key = &scheduledKey{
			RevealKeyID: e.RevealKeyID,
			Kind:        scheduledKeyPost,
			ChatJID:     e.ChatJID.ToNonAD().String(),
			NotifiedAt:  scheduledUnix(e.Mex.Timestamp),
		}
	default:
		return "", false
	}

	fields := append(scheduledFields(id, key.RevealKeyID, nil), zap.String("kind", key.Kind), zap.String("chat", key.ChatJID))
	sm := s.scheduled
	if sm == nil {
		zap.L().Error("scheduled messages are not set up, key lost", fields...)
		return "", false
	}

	for _, text := range []string{key.RevealKeyID, key.ChatJID, key.SenderJID} {
		if strings.ContainsRune(text, 0) || !utf8.ValidString(text) {
			// Postgres takes neither in a TEXT, so its envelope is not stored either.
			zap.L().Error("scheduled message key has an invalid identifier, ignoring it", fields...)
			return "", false
		}
	}

	key.InstanceID = id
	key.CreatedAt = sm.now().Unix()
	if key.NotifiedAt == 0 {
		key.NotifiedAt = key.CreatedAt
	}
	if err := sm.saveKey(key); err != nil {
		zap.L().Error("failed to store scheduled message key, keeping it in memory to try again", append(fields, zap.Error(err))...)
		return "", false
	}
	return key.RevealKeyID, true
}

// handleScheduledNotice runs at the scheduled time of a message: a
// ScheduledMessageReveal brings the key of a message somebody else scheduled, a
// ScheduledMessagePost says that one scheduled on the phone of this account was
// sent. The notice is stored before waiting for a handler slot, which may be
// taken by long media downloads, and whatever the state of the instance.
func (s *Whatsmiau) handleScheduledNotice(id string, evt any) {
	defer recoverScheduled(id)

	revealKeyID, ok := s.recordScheduledNotice(id, evt)
	if !ok {
		return
	}

	s.handlerSemaphore <- struct{}{}
	defer func() { <-s.handlerSemaphore }()
	if instance, eventMap := s.scheduledConsumer(id); instance != nil {
		s.deliverReadyScheduled(id, instance, eventMap, revealKeyID, false)
	}
}

func recoverScheduled(id string) {
	if r := recover(); r != nil {
		zap.L().Error("panic delivering scheduled message",
			zap.String("instance", id), zap.Any("panic", r), zap.Stack("stack"))
	}
}

// scheduledConsumer returns the instance when its webhook takes messages now.
func (s *Whatsmiau) scheduledConsumer(id string) (*models.Instance, map[webhookConfigEvent]bool) {
	instance := s.getInstanceCached(id)
	if instance == nil || (instance.Webhook.Enabled != nil && !*instance.Webhook.Enabled) {
		return nil, nil
	}
	eventMap := webhookEventMap(instance.Webhook.Events)
	if !eventMap[webhookConfigMessagesUpsert] {
		return nil, nil
	}
	return instance, eventMap
}

// runScheduledMaintenance never returns.
func (s *Whatsmiau) runScheduledMaintenance() {
	// Apart from the sweep, which waits for media downloads.
	go func() {
		for {
			time.Sleep(scheduledSweepEvery)
			s.scheduled.saveUnsavedKeys()
		}
	}()

	for {
		wait := scheduledReopenEvery
		if s.scheduled.ensureOpen() {
			s.sweepScheduled()
			wait = scheduledSweepEvery
		}
		time.Sleep(wait)
	}
}

// sweepScheduled delivers what is complete in the database but was not
// delivered when its last half arrived: the process restarted, the database or
// the webhook failed, the instance was offline.
func (s *Whatsmiau) sweepScheduled() {
	defer recoverScheduled("")
	sm := s.scheduled

	var after scheduledRef
	for {
		var refs []scheduledRef
		err := sm.withStore(func(ctx context.Context, store scheduledStore) (err error) {
			refs, err = store.Ready(ctx, sm.now().Unix(), after, scheduledSweepPage)
			return err
		})
		if err != nil {
			zap.L().Error("failed to look for scheduled messages to deliver", zap.Error(err))
			return
		}

		runLoadMiauTasks(refs, func(ref scheduledRef) {
			defer recoverScheduled(ref.InstanceID)
			// Media can only be downloaded while connected.
			client, ok := s.clients.Load(ref.InstanceID)
			if !ok || !sm.online(client) {
				return
			}
			if instance, eventMap := s.scheduledConsumer(ref.InstanceID); instance != nil {
				s.deliverReadyScheduled(ref.InstanceID, instance, eventMap, ref.RevealKeyID, true)
			}
		})

		if len(refs) < scheduledSweepPage {
			break
		}
		after = refs[len(refs)-1]
	}
	sm.prune()
}

func (sm *scheduledMessages) prune() {
	now := sm.now()
	sm.mu.Lock()
	due := now.Sub(sm.lastPrune) >= scheduledPruneEvery
	if due {
		sm.lastPrune = now
		for flightKey, retry := range sm.retries {
			if now.Sub(retry.at) > scheduledRetention { // the envelope is gone
				delete(sm.retries, flightKey)
			}
		}
	}
	sm.mu.Unlock()
	if !due {
		return
	}

	var expired []scheduledExpired
	err := sm.withStore(func(ctx context.Context, store scheduledStore) (err error) {
		expired, err = store.DeleteOlderThan(ctx, now.Add(-scheduledRetention).Unix())
		return err
	})
	if err != nil {
		zap.L().Warn("failed to prune old scheduled messages", zap.Error(err))
	}

	// Delivered envelopes are deleted on delivery: these never reached anybody.
	messageIDs := make(map[string][]string)
	for _, envelope := range expired {
		messageIDs[envelope.InstanceID] = append(messageIDs[envelope.InstanceID], envelope.MessageID)
	}
	for instanceID, ids := range messageIDs {
		zap.L().Warn("scheduled messages discarded without being delivered",
			zap.String("instance", instanceID), zap.Int("count", len(ids)),
			zap.Strings("message_ids", ids[:min(len(ids), scheduledLoggedIDs)]))
	}
}

// handleScheduledUnschedule drops the envelope of a message whose schedule was
// cancelled before its time. Nothing reached the consumer, so nothing is sent.
func (s *Whatsmiau) handleScheduledUnschedule(id string, e *events.Message) {
	targetID := e.Message.GetProtocolMessage().GetKey().GetID()
	fields := []zap.Field{
		zap.String("instance", id),
		zap.String("message_id", targetID),
		zap.String("chat", e.Info.Chat.String()),
		zap.Bool("from_me", e.Info.IsFromMe),
	}
	sm := s.scheduled
	if sm == nil {
		zap.L().Error("scheduled messages are not set up, cancellation ignored", fields...)
		return
	}
	if targetID == "" {
		zap.L().Warn("scheduled message cancellation without a target message", fields...)
		return
	}

	var envelopes []*scheduledEnvelope
	err := sm.persist(func(ctx context.Context, store scheduledStore) (err error) {
		envelopes, err = store.EnvelopesByMessageID(ctx, id, targetID)
		return err
	})
	if err != nil {
		zap.L().Error("failed to load scheduled message to cancel", append(fields, zap.Error(err))...)
		return
	}
	if len(envelopes) == 0 {
		zap.L().Info("scheduled message cancelled, no envelope held for it", fields...)
		return
	}

	for _, envelope := range envelopes {
		held, err := unmarshalHeldScheduledEvent(envelope.Event)
		if err == nil && !sameScheduledSender(&held.Info, &e.Info) {
			zap.L().Warn("scheduled message cancellation from somebody other than its sender, ignoring it",
				append(fields, zap.String("sender", e.Info.Sender.String()))...)
			continue
		}

		flightKey := scheduledFlightKey(envelope)
		if !sm.reserve(flightKey) {
			continue // already on its way to the consumer
		}
		err = sm.persist(func(ctx context.Context, store scheduledStore) error { return store.DeleteEnvelope(ctx, envelope) })
		sm.release(flightKey)
		if err != nil {
			zap.L().Error("failed to delete cancelled scheduled message",
				append(fields, zap.String("reveal_key_id", envelope.RevealKeyID), zap.Error(err))...)
			continue
		}
		zap.L().Info("scheduled message cancelled before its time, discarded",
			append(fields, zap.String("reveal_key_id", envelope.RevealKeyID))...)
	}
}
