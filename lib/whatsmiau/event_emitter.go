package whatsmiau

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/emersion/go-vcard"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"github.com/skip2/go-qrcode"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/lib/proxypool"
	"github.com/verbeux-ai/whatsmiau/models"
	"github.com/verbeux-ai/whatsmiau/services"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"golang.org/x/net/context"
)

type emitter struct {
	url     string
	data    any
	headers map[string]string
	// done, when set, is told once whether the event is safe: accepted by the
	// webhook, or stored in the persistent retry queue. status is the last HTTP
	// status the webhook answered with, 0 when it did not answer.
	done func(delivered bool, status int)
}

func (s *Whatsmiau) getInstance(id string) *models.Instance {
	ctx, c := context.WithTimeout(context.Background(), time.Second*5)
	defer c()

	res, err := s.repo.List(ctx, id)
	if err != nil {
		zap.L().Error("failed to get instanceCached by instance", zap.Error(err))
		return nil
	}

	if len(res) == 0 {
		zap.L().Warn("no instanceCached found by instance", zap.String("instance", id))
		return nil
	}

	return &res[0]
}

func (s *Whatsmiau) getInstanceCached(id string) *models.Instance {
	instanceCached, ok := s.instanceCache.Load(id)
	if ok {
		return &instanceCached
	}

	ctx, c := context.WithTimeout(context.Background(), time.Second*5)
	defer c()

	res, err := s.repo.List(ctx, id)
	if err != nil {
		zap.L().Error("failed to get instanceCached by instance", zap.Error(err))
		return nil
	}

	if len(res) == 0 {
		zap.L().Warn("no instanceCached found by instance", zap.String("instance", id))
		return nil
	}

	s.instanceCache.Store(id, res[0])
	go func() {
		// expires in 10sec
		time.Sleep(time.Second * 10)
		s.instanceCache.Delete(id)
	}()

	return &res[0]
}

func (s *Whatsmiau) startEmitter() {
	workers := env.Env.EmitterWorkers
	if workers <= 0 {
		workers = 50
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for event := range s.emitter {
				s.processEmit(event)
			}
		}()
	}

	for i := 0; i < max(env.Env.HistoryEmitWorkers, 1); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for event := range s.historyEmitter {
				s.processEmit(event)
			}
		}()
	}

	go s.startWebhookRetryLoop()

	wg.Wait()
}

func (s *Whatsmiau) processEmit(event emitter) {
	delivered, status := s.deliverEmit(event)
	if event.done != nil {
		event.done(delivered, status)
	}
}

func (s *Whatsmiau) deliverEmit(event emitter) (delivered bool, status int) {
	data, err := json.Marshal(event.data)
	if err != nil {
		zap.L().Error("failed to marshal event", zap.Error(err))
		return false, 0
	}

	const maxRetries = 2
	backoff := time.Second

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(backoff)
			backoff *= 2
		}

		var success, shouldRetry bool
		success, shouldRetry, status = s.postWebhook(data, event.url, event.headers)
		if success || !shouldRetry {
			return success, status
		}

		if attempt < maxRetries {
			zap.L().Warn("webhook delivery failed, retrying",
				zap.String("url", event.url),
				zap.Int("attempt", attempt+1),
				zap.Int("maxRetries", maxRetries),
			)
		}
	}

	// As tentativas imediatas cobrem ~3 segundos; um restart do consumidor leva
	// dez vezes isso. Daqui em diante o evento vive no Redis até ser entregue.
	zap.L().Warn("webhook delivery failed after immediate retries, handing over to retry queue",
		zap.String("url", event.url),
	)
	return enqueueWebhookRetry(webhookRetryItem{
		URL:     event.url,
		Headers: event.headers,
		Body:    data,
	}), status
}

// doEmit is postWebhook for callers that do not care about the HTTP status.
func (s *Whatsmiau) doEmit(data []byte, url string, headers map[string]string) (success, shouldRetry bool) {
	success, shouldRetry, _ = s.postWebhook(data, url, headers)
	return success, shouldRetry
}

// postWebhook performs a single webhook delivery attempt, bounded by
// env.WebhookTimeout. status is 0 when no answer came.
//
// The timeout has to cover writing the whole body, and a payload carrying inline
// media is measured in megabytes: the old fixed 10s was not enough for the body
// to even leave the machine, so large media never reached the consumer.
func (s *Whatsmiau) postWebhook(data []byte, url string, headers map[string]string) (success, shouldRetry bool, status int) {
	timeout := env.Env.WebhookTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		zap.L().Error("failed to create request", zap.Error(err))
		return false, false, 0
	}

	req.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := s.streamHTTP().Do(req)
	if err != nil {
		zap.L().Error("failed to send webhook", zap.Error(err), zap.String("url", url))
		return false, true, 0 // network error, retry
	}
	defer func() {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return true, false, resp.StatusCode
	}

	if resp.StatusCode >= 500 {
		res, _ := io.ReadAll(resp.Body)
		zap.L().Error("webhook returned server error",
			zap.Int("status", resp.StatusCode),
			zap.String("response", string(res)),
			zap.String("url", url),
		)
		return false, true, resp.StatusCode // server error, retry
	}

	// 4xx: client error, don't retry
	res, _ := io.ReadAll(resp.Body)
	zap.L().Error("webhook returned client error",
		zap.Int("status", resp.StatusCode),
		zap.String("response", string(res)),
		zap.String("url", url),
	)
	return false, false, resp.StatusCode
}

func (s *Whatsmiau) emit(body any, url string, headers map[string]string) {
	s.emitAcked(body, url, headers, nil)
}

// emitAcked queues the event and tells whether it did. done runs on the emitter
// worker once the outcome of the delivery is known.
func (s *Whatsmiau) emitAcked(body any, url string, headers map[string]string, done func(delivered bool, status int)) bool {
	if url == "" {
		return false
	}
	s.emitter <- emitter{url: url, data: body, headers: headers, done: done}
	return true
}

// emitHistoryChunk queues one chunk of a bulk history sync on the history
// queue, apart from live events. It runs inside whatsmeow's history loop, where
// waiting stalls the instance's live message path and its restart/logout, so a
// full queue spills the chunk to the Redis retry queue instead. Only when Redis
// cannot take it either does it wait for room: a late chunk beats a lost one.
func (s *Whatsmiau) emitHistoryChunk(body any, url string, headers map[string]string) {
	if url == "" {
		return
	}
	event := emitter{url: url, data: body, headers: headers}
	select {
	case s.historyEmitter <- event:
		return
	default:
	}

	data, err := json.Marshal(body)
	if err != nil {
		zap.L().Error("failed to marshal history chunk", zap.Error(err))
		return
	}
	if spillHistoryChunk(webhookRetryItem{URL: url, Headers: headers, Body: data}) {
		return
	}
	zap.L().Warn("history queue full and retry queue unavailable, waiting for room", zap.String("url", url))
	s.historyEmitter <- event
}

func (s *Whatsmiau) Handle(id string) whatsmeow.EventHandler {
	return func(evt any) {
		// A resposta do aparelho a um pedido de reenvio de mídia vai direto a
		// quem a espera. Passar pelo semáforo a deixaria na fila atrás dos
		// próprios downloads bloqueados, e o gate de webhook a descartaria —
		// isto aqui não é um evento para o consumidor, é a outra ponta de uma
		// chamada nossa.
		if retry, ok := evt.(*events.MediaRetry); ok {
			deliverMediaRetry(id, retry)
			return
		}

		// whatsmeow dispatches history from a loop of its own and only downloads
		// the next blob after this returns. Handling the bulk history here, not
		// in a goroutine, keeps one decoded blob per instance in memory instead
		// of every blob the phone uploads (that pile-up reached ~10 GB). Nothing
		// on this path may wait on the network: see emitHistoryChunk.
		if hs, ok := evt.(*events.HistorySync); ok && hs.Data != nil && hs.Data.GetSyncType() != waHistorySync.HistorySync_ON_DEMAND {
			s.handleBulkHistorySync(id, hs)
			return
		}

		// WhatsApp does not repeat the key of a scheduled message: it is stored
		// before waiting in line with the other events.
		switch evt.(type) {
		case *events.ScheduledMessageReveal, *events.ScheduledMessagePost:
			go s.handleScheduledNotice(id, evt)
			return
		}

		s.handlerSemaphore <- struct{}{}
		go func() {
			defer func() {
				if r := recover(); r != nil {
					zap.L().Error("panic in event handler",
						zap.String("instance", id),
						zap.Any("panic", r),
						zap.Stack("stack"),
					)
				}
				<-s.handlerSemaphore
			}()
			instance := s.getInstanceCached(id)
			if instance == nil {
				zap.L().Warn("no instance found for event", zap.String("instance", id))
				return
			}

			// Apply alwaysOnline presence on connect, regardless of webhook state
			if _, ok := evt.(*events.Connected); ok && instance.AlwaysOnline != nil {
				s.ApplyPresence(id, *instance.AlwaysOnline)
			}

			// Handle lifecycle events regardless of webhook enabled state
			if _, ok := evt.(*events.LoggedOut); ok {
				s.handleLoggedOut(id)
				return
			}
			if env.Env.CallDebug {
				if offer, ok := evt.(*events.CallOffer); ok {
					s.debugCallOfferShape(id, offer.Data)
				}
			}

			if hs, ok := evt.(*events.HistorySync); ok && hs.Data != nil && hs.Data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND {
				if w, ok := s.pendingSyncs.Load(id); ok &&
					historySyncMatchesChat(hs, w.chat) &&
					historySyncMatchesSend(hs, w.sendID) {
					// Non-blocking send: a stale duplicate blob arriving after a
					// timeout must not stall this event goroutine.
					select {
					case w.ch <- hs:
					default:
					}
				}
				return
			}

			if instance.Webhook.Enabled != nil && !*instance.Webhook.Enabled {
				return
			}

			eventMap := webhookEventMap(instance.Webhook.Events)

			switch e := evt.(type) {
			case *events.Message:
				s.handleMessageEvent(id, instance, e, eventMap)
			case *events.UndecryptableMessage:
				s.handleUndecryptableMessageEvent(id, instance, e, eventMap)
			case *events.Receipt:
				s.handleReceiptEvent(id, instance, e, eventMap)
			case *events.BusinessName:
				s.handleBusinessNameEvent(id, instance, e, eventMap)
			case *events.Contact:
				s.handleContactEvent(id, instance, e, eventMap)
			case *events.Picture:
				s.handlePictureEvent(id, instance, e, eventMap)
			case *events.HistorySync:
				s.handleHistorySyncEvent(id, instance, e, eventMap)
			case *events.GroupInfo:
				// Fora dos handlers de propósito: eles têm gate por evento
				// assinado, e o cache tem de ser invalidado mesmo quando o
				// consumidor não assina CONTACTS_UPSERT.
				invalidateGroupInfoCache(id, e.JID)
				s.handleGroupInfoEvent(id, instance, e, eventMap)
				s.handleGroupParticipantsUpdateEvent(id, instance, e, eventMap)
			case *events.JoinedGroup:
				invalidateGroupInfoCache(id, e.JID)
				s.handleJoinedGroupEvent(id, instance, e, eventMap)
			case *events.PushName:
				s.handlePushNameEvent(id, instance, e, eventMap)
			case *events.CallOffer:
				s.handleCallOfferEvent(id, instance, e, eventMap)
			case *events.CallOfferNotice:
				s.handleCallOfferNoticeEvent(id, instance, e, eventMap)
			case *events.CallPreAccept:
				s.handleCallPreAcceptEvent(id, instance, e, eventMap)
			case *events.CallAccept:
				s.handleCallAcceptEvent(id, instance, e, eventMap)
			case *events.CallTransport:
				s.handleCallTransportEvent(id, instance, e, eventMap)
			case *events.CallRelayLatency:
				s.handleCallRelayLatencyEvent(id, instance, e, eventMap)
			case *events.CallReject:
				s.handleCallRejectEvent(id, instance, e, eventMap)
			case *events.CallTerminate:
				s.handleCallTerminateEvent(id, instance, e, eventMap)
			case *events.Connected:
				s.handleConnectionUpdateEvent(id, instance, "open", 200, eventMap)
			case *events.Disconnected:
				s.handleConnectionUpdateEvent(id, instance, "close", 0, eventMap)
				s.stopHistorySyncWatchdog(id)
			case *events.ConnectFailure:
				s.handleConnectionUpdateEvent(id, instance, "close", int(e.Reason), eventMap)
				s.stopHistorySyncWatchdog(id)
			case *events.StreamReplaced:
				s.stopHistorySyncWatchdog(id)
			case *events.KeepAliveTimeout:
				// The socket can stay CONNECTED while silently receiving nothing
				// (zombie socket). Surfacing this is the only early warning.
				zap.L().Error("keepalive timeout",
					zap.String("instance", id),
					zap.Int("error_count", e.ErrorCount),
					zap.Time("last_success", e.LastSuccess))
			case *events.KeepAliveRestored:
				zap.L().Warn("keepalive restored", zap.String("instance", id))
			case *events.TemporaryBan:
				zap.L().Error("instance temporarily banned",
					zap.String("instance", id),
					zap.String("code", e.Code.String()),
					zap.Duration("expire", e.Expire))
			case *events.OfflineSyncPreview:
				zap.L().Info("offline sync preview",
					zap.String("instance", id),
					zap.Int("messages", e.Messages),
					zap.Int("receipts", e.Receipts),
					zap.Int("notifications", e.Notifications))
			case *events.OfflineSyncCompleted:
				zap.L().Info("offline sync completed",
					zap.String("instance", id),
					zap.Int("count", e.Count))
			default:
				zap.L().Debug("unknown event", zap.String("type", fmt.Sprintf("%T", evt)), zap.Any("raw", evt))
			}
		}()
	}
}

func (s *Whatsmiau) handleLoggedOut(id string) {
	s.stopHistorySyncWatchdog(id)

	client, ok := s.clients.Load(id)
	if ok {
		if err := s.deleteDeviceIfExists(context.Background(), client); err != nil {
			// Sem `return`: o device pode ter ficado no banco, mas a instância
			// tem de sair do mapa de qualquer jeito. Sair daqui com o cliente
			// registrado era o que criava o zumbi — deslogado, sem device
			// utilizável e ainda assim processando evento.
			zap.L().Error("failed to delete device for instance", zap.String("instance", id), zap.Error(err))
		}
	}

	s.deleteClient(id)
	proxypool.Release(id)
}
// Outcomes recorded by traceGroupMessage for each group message that reaches
// handleMessageEvent.
const (
	groupMessageForwarded        = "forwarded"
	groupMessageRevoke           = "revoke"
	groupMessageSkippedProtocol  = "skipped_protocol"
	groupMessageWebhookEventOff  = "skipped_webhook_event_off"
	groupMessageGroupsIgnored    = "skipped_groups_ignored"
	groupMessageStatusIgnored    = "skipped_status"
	groupMessageConversionFailed = "conversion_failed"
	groupMessageScheduledHeld    = "scheduled_held"
)

// traceGroupMessage leaves one Info line per group message this device
// received, with what happened to it. Without it, "WhatsApp never delivered it
// to the linked device" and "it arrived and was dropped here" left the same
// trace: none (#1687 do Zapeada). Only identifiers are logged, never content.
func traceGroupMessage(id string, e *events.Message, outcome string) {
	if e == nil || !e.Info.IsGroup {
		return
	}
	zap.L().Info("group message received",
		zap.String("instance", id),
		zap.String("message_id", e.Info.ID),
		zap.String("chat", e.Info.Chat.String()),
		zap.String("sender", e.Info.Sender.String()),
		zap.Bool("from_me", e.Info.IsFromMe),
		zap.String("type", e.Info.Type),
		zap.Time("timestamp", e.Info.Timestamp),
		zap.String("outcome", outcome))
}

func (s *Whatsmiau) handleMessageEvent(id string, instance *models.Instance, e *events.Message, eventMap map[webhookConfigEvent]bool) {
	s.emitMessageEvent(id, instance, e, eventMap, nil)
}

// emitMessageEvent tells whether a messages.upsert was queued for the webhook.
// Only then is done called, once the outcome of its delivery is known.
func (s *Whatsmiau) emitMessageEvent(id string, instance *models.Instance, e *events.Message, eventMap map[webhookConfigEvent]bool, done func(delivered bool, status int)) (emitted bool) {
	e = s.unwrapSecretEdit(id, e)

	outcome := groupMessageForwarded
	defer func() { traceGroupMessage(id, e, outcome) }()

	if e.Message != nil {
		if pm := e.Message.GetProtocolMessage(); pm != nil {
			switch pm.GetType() {
			case waE2E.ProtocolMessage_REVOKE:
				outcome = groupMessageRevoke
				s.handleMessageDeleteEvent(id, instance, e, eventMap)
				return false
			case waE2E.ProtocolMessage_MESSAGE_EDIT:
				// Edits keep flowing through MESSAGES_UPSERT: whatsmeow already
				// unwrapped the EditedMessage envelope, so the protocol message
				// reaches the consumer verbatim via the protojson fallback and
				// carries the target key plus the new content.
			case waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE:
				outcome = groupMessageSkippedProtocol + ":" + pm.GetType().String()
				s.handleScheduledUnschedule(id, e)
				return false
			default:
				// Ephemeral settings, app state sync keys, peer data operations
				// and friends carry no user-visible content. Emitting them would
				// create empty messages on the consumer side.
				zap.L().Debug("skipping non-content protocol message",
					zap.String("instance", id),
					zap.String("type", pm.GetType().String()))
				outcome = groupMessageSkippedProtocol + ":" + pm.GetType().String()
				return false
			}
		}
	}

	// A message scheduled inside WhatsApp arrives unreadable and is held until
	// its scheduled time; only what the consumer would receive is worth holding.
	if isScheduledEnvelope(e.Message) && eventMap[webhookConfigMessagesUpsert] &&
		!canIgnoreGroup(e, instance) && !canIgnoreMessage(e) &&
		s.holdScheduledEnvelope(id, instance, e, eventMap) {
		outcome = groupMessageScheduledHeld
		return false
	}

	if instance.ReadMessages != nil && *instance.ReadMessages && !e.Info.IsFromMe {
		if client, ok := s.clients.Load(id); ok {
			if err := client.MarkRead(context.Background(), []types.MessageID{e.Info.ID}, e.Info.Timestamp, e.Info.Chat, e.Info.Sender); err != nil {
				zap.L().Error("failed to mark message as read", zap.String("instance", id), zap.Error(err))
			}
		}
	}

	if !eventMap[webhookConfigMessagesUpsert] {
		outcome = groupMessageWebhookEventOff
		return false
	}

	if canIgnoreGroup(e, instance) {
		outcome = groupMessageGroupsIgnored
		return false
	}

	if canIgnoreMessage(e) {
		outcome = groupMessageStatusIgnored
		return false
	}

	messageData := s.convertEventMessage(id, instance, e)
	if messageData == nil {
		zap.L().Error("failed to convert event", zap.String("id", id), zap.String("type", fmt.Sprintf("%T", e)), zap.Any("raw", e))
		outcome = groupMessageConversionFailed
		return false
	}

	messageData.InstanceId = instance.ID

	dateTime := time.Unix(int64(messageData.MessageTimestamp), 0)
	wookMessage := &WookEvent[WookMessageData]{
		Instance: instance.ID,
		Data:     messageData,
		DateTime: dateTime,
		Event:    WookMessagesUpsert,
	}

	if wookMessage.Data.Message != nil && len(wookMessage.Data.Message.Base64) > 0 {
		b64Temp := wookMessage.Data.Message.Base64
		wookMessage.Data.Message.Base64 = ""
		zap.L().Debug("message event", zap.String("instance", id), zap.Any("data", wookMessage.Data))
		wookMessage.Data.Message.Base64 = b64Temp
	} else if wookMessage.Data.Message != nil {
		zap.L().Debug("message event", zap.String("instance", id), zap.Any("data", wookMessage.Data))
	}

	return s.emitAcked(wookMessage, instance.Webhook.Url, instance.Webhook.Headers, done)
}

// handleUndecryptableMessageEvent surfaces a message that arrived but could not
// be decrypted. whatsmeow has already exhausted its retry receipts by this
// point; without this handler the message is lost with no trace at all, which
// is what made past "lost message" incidents impossible to diagnose.
func (s *Whatsmiau) handleUndecryptableMessageEvent(id string, instance *models.Instance, e *events.UndecryptableMessage, eventMap map[webhookConfigEvent]bool) {
	ctx, c := context.WithTimeout(context.Background(), time.Second*10)
	defer c()

	chatJid, chatLid := s.GetJidLid(ctx, id, e.Info.Chat)
	senderJid, _ := s.GetJidLid(ctx, id, e.Info.Sender)

	// Logged unconditionally: this is the signal that a message was lost, and it
	// must not depend on the instance subscribing to the webhook event.
	zap.L().Error("undecryptable message",
		zap.String("instance", id),
		zap.String("message_id", e.Info.ID),
		zap.String("chat", chatJid),
		zap.String("sender", senderJid),
		zap.Bool("is_unavailable", e.IsUnavailable),
		zap.String("unavailable_type", string(e.UnavailableType)),
		zap.String("decrypt_fail_mode", string(e.DecryptFailMode)),
		zap.Time("timestamp", e.Info.Timestamp))

	if !eventMap[webhookConfigMessagesUndecryptable] {
		return
	}

	if canIgnoreGroup(e, instance) {
		return
	}

	addressingMode := "lid"
	if chatLid == "" {
		addressingMode = "jid"
	}

	data := &WookMessageUndecryptableData{
		Key: &WookKey{
			RemoteJid:      chatJid,
			RemoteLid:      chatLid,
			FromMe:         e.Info.IsFromMe,
			Id:             e.Info.ID,
			Participant:    senderJid,
			AddressingMode: addressingMode,
		},
		PushName:         strings.TrimSpace(e.Info.PushName),
		IsUnavailable:    e.IsUnavailable,
		UnavailableType:  string(e.UnavailableType),
		DecryptFailMode:  string(e.DecryptFailMode),
		IsGroup:          e.Info.IsGroup,
		MessageTimestamp: int(e.Info.Timestamp.Unix()),
		InstanceId:       instance.ID,
	}

	s.emit(&WookEvent[WookMessageUndecryptableData]{
		Instance: instance.ID,
		Data:     data,
		DateTime: time.Now(),
		Event:    WookMessagesUndecryptable,
	}, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) handleMessageDeleteEvent(id string, instance *models.Instance, e *events.Message, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigMessagesDelete] {
		return
	}

	if canIgnoreGroup(e, instance) {
		return
	}

	if canIgnoreMessage(e) {
		return
	}

	pm := e.Message.GetProtocolMessage()
	pKey := pm.GetKey()
	if pKey == nil {
		return
	}

	ctx, c := context.WithTimeout(context.Background(), time.Second*5)
	defer c()

	remoteJid, _ := s.GetJidLid(ctx, id, e.Info.Chat)

	keyRemoteJid := pKey.GetRemoteJID()
	if keyRemoteJid == "" {
		keyRemoteJid = remoteJid
	}

	deleteData := &WookMessageDeleteData{
		Id:          pKey.GetID(),
		RemoteJid:   keyRemoteJid,
		FromMe:      pKey.GetFromMe(),
		Participant: pKey.GetParticipant(),
		Status:      "DELETED",
		InstanceId:  instance.ID,
	}

	wookEvent := &WookEvent[WookMessageDeleteData]{
		Instance: instance.ID,
		Data:     deleteData,
		DateTime: time.Now(),
		Event:    WookMessagesDelete,
	}

	zap.L().Debug("message delete event", zap.String("instance", id), zap.Any("data", deleteData))
	s.emit(wookEvent, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) handleReceiptEvent(id string, instance *models.Instance, e *events.Receipt, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigMessagesUpdate] {
		return
	}

	if canIgnoreGroup(e, instance) {
		return
	}

	data := s.convertEventReceipt(id, e)
	if data == nil {
		return
	}

	for _, event := range data {
		wookData := &WookEvent[WookMessageUpdateData]{
			Instance: instance.ID,
			Data:     &event,
			DateTime: e.Timestamp,
			Event:    WookMessagesUpdate,
		}

		s.emit(wookData, instance.Webhook.Url, instance.Webhook.Headers)
	}
}

func (s *Whatsmiau) handleBusinessNameEvent(id string, instance *models.Instance, e *events.BusinessName, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigContactsUpsert] {
		return
	}

	data := s.convertBusinessName(id, e)
	if data == nil {
		zap.L().Error("failed to convert business name", zap.String("id", id), zap.String("type", fmt.Sprintf("%T", e)), zap.Any("raw", e))
		return
	}

	wookData := &WookEvent[WookContactUpsertData]{
		Instance: instance.ID,
		Data:     &WookContactUpsertData{*data},
		DateTime: time.Now(),
		Event:    WookContactsUpsert,
	}

	s.emit(wookData, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) handleContactEvent(id string, instance *models.Instance, e *events.Contact, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigContactsUpsert] {
		return
	}

	if canIgnoreGroup(e, instance) {
		return
	}

	data := s.convertContact(id, e)
	if data == nil {
		zap.L().Error("failed to convert contact", zap.String("id", id), zap.String("type", fmt.Sprintf("%T", e)), zap.Any("raw", e))
		return
	}

	wookData := &WookEvent[WookContactUpsertData]{
		Instance: instance.ID,
		Data:     &WookContactUpsertData{*data},
		DateTime: time.Now(),
		Event:    WookContactsUpsert,
	}

	s.emit(wookData, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) handlePictureEvent(id string, instance *models.Instance, e *events.Picture, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigContactsUpsert] {
		return
	}

	data := s.convertPicture(id, e)
	if data == nil {
		return
	}

	wookData := &WookEvent[WookContactUpsertData]{
		Instance: instance.ID,
		Data:     &WookContactUpsertData{*data},
		DateTime: e.Timestamp,
		Event:    WookContactsUpsert,
	}

	s.emit(wookData, instance.Webhook.Url, instance.Webhook.Headers)
}

var (
	historySyncWatchdog sync.Map
	historySyncProgress sync.Map
)

const historySyncTimeout = 180 * time.Second

// handleBulkHistorySync runs inside whatsmeow's history loop (see Handle):
// blocking here holds back the next blob, which is the point.
func (s *Whatsmiau) handleBulkHistorySync(id string, e *events.HistorySync) {
	defer func() {
		if r := recover(); r != nil {
			zap.L().Error("panic in history sync handler",
				zap.String("instance", id),
				zap.Any("panic", r),
				zap.Stack("stack"),
			)
		}
	}()

	instance := s.getInstanceCached(id)
	if instance == nil {
		zap.L().Warn("no instance found for event", zap.String("instance", id))
		return
	}
	if instance.Webhook.Enabled != nil && !*instance.Webhook.Enabled {
		return
	}

	s.handleHistorySyncEvent(id, instance, e, webhookEventMap(instance.Webhook.Events))
}

func (s *Whatsmiau) handleHistorySyncEvent(id string, instance *models.Instance, e *events.HistorySync, eventMap map[webhookConfigEvent]bool) {
	if e == nil || e.Data == nil {
		return
	}

	progress := e.Data.GetProgress()
	isLatest := progress >= 100

	// An on-demand sync is the answer to an explicit recovery request (a lost
	// message being re-fetched from the phone). It must be delivered regardless
	// of SyncFullHistory, which only governs the bulk import at pairing time.
	onDemand := e.Data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND

	// Contacts are read before the message loop releases the conversations.
	// Their photos are network calls, so fetching them and sending the contacts
	// happens off this loop.
	if eventMap[webhookConfigContactsUpsert] {
		if contacts := s.collectHistoryContacts(id, e.Data.GetPushnames(), e.Data.Conversations); len(contacts) > 0 {
			url, headers := instance.Webhook.Url, instance.Webhook.Headers
			go func() {
				s.contactPicSlots <- struct{}{}
				defer func() { <-s.contactPicSlots }()
				data := s.attachContactPics(id, contacts)
				if len(data) == 0 {
					return
				}
				s.emit(&WookEvent[WookContactUpsertData]{
					Instance: instance.ID,
					Data:     &data,
					DateTime: time.Now(),
					Event:    WookContactsUpsert,
				}, url, headers)
			}()
		}
	}

	if !(instance.FullHistoryEnabled() || onDemand) || !eventMap[webhookConfigMessagesSet] {
		return
	}

	prog := int(progress)
	syncType := e.Data.GetSyncType().String()
	chunks := newHistoryChunker(env.Env.HistorySyncChunkSize, func(messages []WookMessageData, last bool) {
		latest := isLatest && last
		s.emitHistoryChunk(&WookEvent[[]WookMessageData]{
			Instance: instance.ID,
			Data:     &messages,
			DateTime: time.Now(),
			Event:    WookMessagesSet,
			IsLatest: &latest,
			Progress: &prog,
			SyncType: syncType,
		}, instance.Webhook.Url, instance.Webhook.Headers)
	})

	for i, conv := range e.Data.Conversations {
		// The JID lookups hit the store; a budget per conversation keeps a long
		// blob from running its last lookups on an expired deadline.
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		for _, msg := range conv.GetMessages() {
			if msg.Message == nil || msg.Message.Message == nil {
				continue
			}

			messageData := s.buildMessageDataFromHistory(ctx, id, msg.Message, conv.GetName(), conv.GetDisplayName())
			if messageData == nil {
				continue
			}

			messageData.InstanceId = instance.ID
			chunks.add(*messageData)
		}
		cancel()
		// Its messages are copied into chunks already; the blob would otherwise
		// stay whole in memory until the last chunk is built.
		e.Data.Conversations[i] = nil
	}
	chunks.finish()

	// The watchdog tracks the bulk import only. An on-demand sync carries no
	// meaningful progress, so letting it touch the watchdog would either
	// abort a running import or keep one alive forever.
	if !onDemand {
		if isLatest {
			s.stopHistorySyncWatchdog(id)
		} else {
			historySyncProgress.Store(id, progress)
			s.resetHistorySyncWatchdog(id)
		}
	}
}

// historyChunker cuts a blob's messages into webhook-sized chunks. It holds
// one full chunk back so the final one, and only that one, is sent with
// last=true, even when the count divides evenly.
type historyChunker struct {
	size    int
	send    func(messages []WookMessageData, last bool)
	held    []WookMessageData
	current []WookMessageData
}

func newHistoryChunker(size int, send func(messages []WookMessageData, last bool)) *historyChunker {
	if size <= 0 {
		size = 250
	}
	return &historyChunker{size: size, send: send, current: make([]WookMessageData, 0, size)}
}

func (c *historyChunker) add(m WookMessageData) {
	c.current = append(c.current, m)
	if len(c.current) < c.size {
		return
	}
	if c.held != nil {
		c.send(c.held, false)
	}
	c.held = c.current
	c.current = make([]WookMessageData, 0, c.size)
}

func (c *historyChunker) finish() {
	switch {
	case c.held != nil && len(c.current) == 0:
		c.send(c.held, true)
	case c.held != nil:
		c.send(c.held, false)
		c.send(c.current, true)
	case len(c.current) > 0:
		c.send(c.current, true)
	}
	c.held, c.current = nil, nil
}

func cleanHistorySyncState(id string) {
	historySyncWatchdog.Delete(id)
	historySyncProgress.Delete(id)
}

func (s *Whatsmiau) resetHistorySyncWatchdog(id string) {
	if existing, ok := historySyncWatchdog.Load(id); ok {
		existing.(*time.Timer).Reset(historySyncTimeout)
		return
	}

	newTimer := time.AfterFunc(historySyncTimeout, func() {
		cleanHistorySyncState(id)
	})
	actual, loaded := historySyncWatchdog.LoadOrStore(id, newTimer)
	if loaded {
		newTimer.Stop()
		actual.(*time.Timer).Reset(historySyncTimeout)
	}
}

func (s *Whatsmiau) stopHistorySyncWatchdog(id string) {
	if watchdog, ok := historySyncWatchdog.Load(id); ok {
		watchdog.(*time.Timer).Stop()
	}
	cleanHistorySyncState(id)
}

func (s *Whatsmiau) handleGroupInfoEvent(id string, instance *models.Instance, e *events.GroupInfo, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigContactsUpsert] {
		return
	}

	if instance.GroupsIgnore != nil && *instance.GroupsIgnore {
		return
	}

	data := s.convertGroupInfo(id, e)
	if data == nil {
		zap.L().Debug("failed to convert group info", zap.String("id", id), zap.String("type", fmt.Sprintf("%T", e)), zap.Any("raw", e))
		return
	}

	wookData := &WookEvent[WookContactUpsertData]{
		Instance: instance.ID,
		Data:     &WookContactUpsertData{*data},
		DateTime: time.Now(),
		Event:    WookContactsUpsert,
	}

	s.emit(wookData, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) emitGroupParticipantsUpdate(id string, instance *models.Instance, groupJID string, author string, participantJIDs []types.JID, timestamp time.Time, action string, admin *bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	participants := make([]WookGroupParticipantJID, 0, len(participantJIDs))
	participantsData := make([]WookGroupParticipantsDataItem, 0, len(participantJIDs))

	for _, j := range participantJIDs {
		jid, lid := s.GetJidLid(ctx, id, j)

		p := WookGroupParticipantJID{
			ID:          lid,
			PhoneNumber: jid,
			Admin:       admin,
		}

		participants = append(participants, p)
		participantsData = append(participantsData, WookGroupParticipantsDataItem{
			JID: p,
		})
	}

	data := &WookGroupParticipantsUpdateData{
		ID:               groupJID,
		Author:           author,
		Participants:     participants,
		Action:           action,
		ParticipantsData: participantsData,
	}

	wookEvent := &WookEvent[WookGroupParticipantsUpdateData]{
		Instance: instance.ID,
		Data:     data,
		DateTime: timestamp,
		Sender:   instance.RemoteJID,
		Event:    WookGroupParticipantsUpdate,
	}

	s.emit(wookEvent, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) handleGroupParticipantsUpdateEvent(id string, instance *models.Instance, e *events.GroupInfo, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigGroupParticipantsUpdate] {
		return
	}

	if instance.GroupsIgnore != nil && *instance.GroupsIgnore {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	groupJID := e.JID.ToNonAD().String()

	var author string
	if e.Sender != nil {
		_, author = s.GetJidLid(ctx, id, *e.Sender)
	}

	if len(e.Join) > 0 {
		s.emitGroupParticipantsUpdate(id, instance, groupJID, author, e.Join, e.Timestamp, "add", nil)
	}

	if len(e.Leave) > 0 {
		s.emitGroupParticipantsUpdate(id, instance, groupJID, author, e.Leave, e.Timestamp, "remove", nil)
	}

	if len(e.Promote) > 0 {
		admin := true
		s.emitGroupParticipantsUpdate(id, instance, groupJID, author, e.Promote, e.Timestamp, "promote", &admin)
	}

	if len(e.Demote) > 0 {
		admin := false
		s.emitGroupParticipantsUpdate(id, instance, groupJID, author, e.Demote, e.Timestamp, "demote", &admin)
	}
}

func (s *Whatsmiau) handleJoinedGroupEvent(id string, instance *models.Instance, e *events.JoinedGroup, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigGroupParticipantsUpdate] {
		return
	}

	if instance.GroupsIgnore != nil && *instance.GroupsIgnore {
		return
	}

	if instance.RemoteJID == "" {
		return
	}

	instanceJID, err := types.ParseJID(instance.RemoteJID)
	if err != nil {
		zap.L().Warn("failed to parse instance RemoteJID for JoinedGroup event",
			zap.String("instance", id),
			zap.String("remoteJID", instance.RemoteJID),
			zap.Error(err),
		)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var author string
	if e.Sender != nil {
		_, author = s.GetJidLid(ctx, id, *e.Sender)
	}

	s.emitGroupParticipantsUpdate(id, instance, e.JID.ToNonAD().String(), author, []types.JID{instanceJID}, time.Now(), "add", nil)
}

func (s *Whatsmiau) handlePushNameEvent(id string, instance *models.Instance, e *events.PushName, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigContactsUpsert] {
		return
	}

	if canIgnoreGroup(e, instance) {
		return
	}

	data := s.convertPushName(id, e)
	if data == nil {
		zap.L().Error("failed to convert pushname", zap.String("id", id), zap.String("type", fmt.Sprintf("%T", e)), zap.Any("raw", e))
		return
	}

	wookData := &WookEvent[WookContactUpsertData]{
		Instance: instance.ID,
		Data:     &WookContactUpsertData{*data},
		DateTime: time.Now(),
		Event:    WookContactsUpsert,
	}

	s.emit(wookData, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) handleConnectionUpdateEvent(id string, instance *models.Instance, state string, statusReason int, eventMap map[webhookConfigEvent]bool) {
	if !eventMap[webhookConfigConnectionUpdate] {
		return
	}

	data := &WookConnectionUpdateData{
		Instance:     instance.ID,
		State:        state,
		StatusReason: statusReason,
	}

	if state == "open" {
		if client, ok := s.clients.Load(id); ok && client.Store != nil && client.Store.ID != nil {
			data.Wuid = client.Store.ID.ToNonAD().String()
			data.ProfileName = client.Store.PushName
		}
		data.Lid = s.OwnLID(id)
	}

	wookEvent := &WookEvent[WookConnectionUpdateData]{
		Instance: instance.ID,
		Data:     data,
		DateTime: time.Now(),
		Event:    WookConnectionUpdate,
	}

	zap.L().Debug("connection update event", zap.String("instance", id), zap.Any("data", data))
	s.emit(wookEvent, instance.Webhook.Url, instance.Webhook.Headers)
}

// emitQRCodeUpdated envia o evento qrcode.updated para o webhook, permitindo
// que o CRM exiba o QR de forma assíncrona (paridade com a Evolution API, que
// entrega o QR por evento além da resposta síncrona de /connect).
func (s *Whatsmiau) emitQRCodeUpdated(id, code, pairingCode string) {
	instance := s.getInstanceCached(id)
	if instance == nil || instance.Webhook.Enabled == nil || !*instance.Webhook.Enabled {
		return
	}

	if !webhookEventMap(instance.Webhook.Events)[webhookConfigQRCodeUpdated] {
		return
	}

	var base64Png string
	if png, err := qrcode.Encode(code, qrcode.Medium, 256); err != nil {
		zap.L().Error("failed to encode qrcode for webhook", zap.String("instance", id), zap.Error(err))
	} else {
		base64Png = "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
	}

	wookEvent := &WookEvent[WookQRCodeUpdateData]{
		Instance: instance.ID,
		Data: &WookQRCodeUpdateData{
			Instance:   instance.ID,
			StatusCode: 200,
			QRCode: &WookQRCode{
				Instance:    instance.ID,
				Code:        code,
				Base64:      base64Png,
				PairingCode: pairingCode,
			},
		},
		DateTime: time.Now(),
		Event:    WookQRCodeUpdated,
	}

	zap.L().Debug("qrcode updated event", zap.String("instance", id))
	s.emit(wookEvent, instance.Webhook.Url, instance.Webhook.Headers)
}

func (s *Whatsmiau) emitConnectionUpdate(id string, state string, statusReason int) {
	instance := s.getInstanceCached(id)
	if instance == nil || instance.Webhook.Enabled == nil || !*instance.Webhook.Enabled {
		return
	}

	eventMap := webhookEventMap(instance.Webhook.Events)
	s.handleConnectionUpdateEvent(id, instance, state, statusReason, eventMap)
}

// parseWAMessage converts a raw waE2E.Message into our internal representation.
// It only inspects the content of the protobuf message itself –
// media upload (URL/Base64 generation) is handled later by the caller.
func (s *Whatsmiau) parseWAMessage(m *waE2E.Message) (string, *WookMessageRaw, *waE2E.ContextInfo) {
	var messageType string
	raw := &WookMessageRaw{}
	var ci *waE2E.ContextInfo

	// === Prioritize action-like messages ===
	if r := m.GetReactionMessage(); r != nil {
		messageType = "reactionMessage"
		reactionKey := &WookKey{}
		if rk := r.GetKey(); rk != nil {
			reactionKey.RemoteJid = rk.GetRemoteJID()
			reactionKey.FromMe = rk.GetFromMe()
			reactionKey.Id = rk.GetID()
			reactionKey.Participant = rk.GetParticipant()
		}
		raw.ReactionMessage = &ReactionMessageRaw{
			Text:              r.GetText(),
			SenderTimestampMs: i64(r.GetSenderTimestampMS()),
			Key:               reactionKey,
		}
	} else if lr := m.GetListResponseMessage(); lr != nil {
		messageType = "listResponseMessage"
		listType := lr.GetListType().String()
		var selectedRowID string
		if ssr := lr.GetSingleSelectReply(); ssr != nil {
			selectedRowID = ssr.GetSelectedRowID()
		}
		raw.ListResponseMessage = &WookListMessageRaw{
			ListType: listType,
			SingleSelectReply: &WookListMessageRawListSingleSelectReply{
				SelectedRowId: selectedRowID,
			},
		}
	} else if br := m.GetButtonsResponseMessage(); br != nil {
		messageType = "buttonsResponseMessage"
		raw.Conversation = br.GetSelectedDisplayText()
		ci = br.GetContextInfo()
	} else if img := m.GetImageMessage(); img != nil {
		messageType = "imageMessage"
		ci = img.GetContextInfo()
		raw.ImageMessage = &WookImageMessageRaw{
			Url:               img.GetURL(),
			Mimetype:          img.GetMimetype(),
			FileSha256:        b64(img.GetFileSHA256()),
			FileLength:        u64(img.GetFileLength()),
			Height:            int(img.GetHeight()),
			Width:             int(img.GetWidth()),
			Caption:           img.GetCaption(),
			MediaKey:          b64(img.GetMediaKey()),
			FileEncSha256:     b64(img.GetFileEncSHA256()),
			DirectPath:        img.GetDirectPath(),
			MediaKeyTimestamp: i64(img.GetMediaKeyTimestamp()),
			JpegThumbnail:     b64(img.GetJPEGThumbnail()),
			ViewOnce:          img.GetViewOnce(),
		}
	} else if aud := m.GetAudioMessage(); aud != nil {
		messageType = "audioMessage"
		ci = aud.GetContextInfo()
		raw.AudioMessage = &WookAudioMessageRaw{
			Url:               aud.GetURL(),
			Mimetype:          aud.GetMimetype(),
			FileSha256:        b64(aud.GetFileSHA256()),
			FileLength:        u64(aud.GetFileLength()),
			Seconds:           int(aud.GetSeconds()),
			Ptt:               aud.GetPTT(),
			MediaKey:          b64(aud.GetMediaKey()),
			FileEncSha256:     b64(aud.GetFileEncSHA256()),
			DirectPath:        aud.GetDirectPath(),
			MediaKeyTimestamp: i64(aud.GetMediaKeyTimestamp()),
			Waveform:          b64(aud.GetWaveform()),
			ViewOnce:          aud.GetViewOnce(),
		}
	} else if doc := m.GetDocumentMessage(); doc != nil {
		messageType = "documentMessage"
		ci = doc.GetContextInfo()
		raw.DocumentMessage = &WookDocumentMessageRaw{
			Url:               doc.GetURL(),
			Mimetype:          doc.GetMimetype(),
			Title:             doc.GetTitle(),
			FileSha256:        b64(doc.GetFileSHA256()),
			FileLength:        u64(doc.GetFileLength()),
			PageCount:         int(doc.GetPageCount()),
			MediaKey:          b64(doc.GetMediaKey()),
			FileName:          doc.GetFileName(),
			FileEncSha256:     b64(doc.GetFileEncSHA256()),
			DirectPath:        doc.GetDirectPath(),
			MediaKeyTimestamp: i64(doc.GetMediaKeyTimestamp()),
			ContactVcard:      doc.GetContactVcard(),
			JpegThumbnail:     b64(doc.GetJPEGThumbnail()),
			Caption:           doc.GetCaption(),
		}
	} else if video := m.GetVideoMessage(); video != nil {
		messageType = "videoMessage"
		raw.VideoMessage = &WookVideoMessageRaw{
			Url:               video.GetURL(),
			Mimetype:          video.GetMimetype(),
			Caption:           video.GetCaption(),
			FileSha256:        b64(video.GetFileSHA256()),
			FileLength:        u64(video.GetFileLength()),
			Seconds:           video.GetSeconds(),
			MediaKey:          b64(video.GetMediaKey()),
			FileEncSha256:     b64(video.GetFileEncSHA256()),
			DirectPath:        video.GetDirectPath(),
			MediaKeyTimestamp: i64(video.GetMediaKeyTimestamp()),
			JPEGThumbnail:     b64(video.GetJPEGThumbnail()),
			GIFPlayback:       video.GetGifPlayback(),
			ViewOnce:          video.GetViewOnce(),
			Height:            int(video.GetHeight()),
			Width:             int(video.GetWidth()),
		}
		ci = video.GetContextInfo()
	} else if contact := m.GetContactMessage(); contact != nil {
		card, err := vcard.NewDecoder(strings.NewReader(contact.GetVcard())).Decode()
		if err != nil {
			zap.L().Error("decode card error", zap.Error(err))
		}

		messageType = "contactMessage"
		raw.ContactMessage = &ContactMessageRaw{
			VCard:        contact.GetVcard(),
			DisplayName:  contact.GetDisplayName(),
			DecodedVcard: card,
		}
		ci = contact.GetContextInfo()
	} else if contactArray := m.GetContactsArrayMessage(); contactArray != nil {
		messageType = "contactsArrayMessage"
		var contacts []ContactMessageRaw
		for _, contact := range contactArray.Contacts {
			card, err := vcard.NewDecoder(strings.NewReader(contact.GetVcard())).Decode()
			if err != nil {
				zap.L().Error("decode card error", zap.Error(err))
			}

			contacts = append(contacts, ContactMessageRaw{
				VCard:        contact.GetVcard(),
				DisplayName:  contact.GetDisplayName(),
				DecodedVcard: card,
			})
		}
		raw.ContactsArrayMessage = &ContactsArrayMessageRaw{
			DisplayName: contactArray.GetDisplayName(),
			Contacts:    contacts,
		}
		ci = contactArray.GetContextInfo()
	} else if sticker := m.GetStickerMessage(); sticker != nil {
		messageType = "stickerMessage"
		ci = sticker.GetContextInfo()
		raw.StickerMessage = &WookStickerMessageRaw{
			Url:               sticker.GetURL(),
			FileSha256:        b64(sticker.GetFileSHA256()),
			FileEncSha256:     b64(sticker.GetFileEncSHA256()),
			MediaKey:          b64(sticker.GetMediaKey()),
			Mimetype:          sticker.GetMimetype(),
			DirectPath:        sticker.GetDirectPath(),
			FileLength:        u64(sticker.GetFileLength()),
			MediaKeyTimestamp: i64(sticker.GetMediaKeyTimestamp()),
			IsAnimated:        sticker.GetIsAnimated(),
			PngThumbnail:      b64(sticker.GetPngThumbnail()),
			Height:            int(sticker.GetHeight()),
			Width:             int(sticker.GetWidth()),
		}
	} else if loc := m.GetLocationMessage(); loc != nil {
		messageType = "locationMessage"
		ci = loc.GetContextInfo()
		raw.LocationMessage = &WookLocationMessageRaw{
			DegreesLatitude:  loc.GetDegreesLatitude(),
			DegreesLongitude: loc.GetDegreesLongitude(),
			Name:             loc.GetName(),
			Address:          loc.GetAddress(),
			Url:              loc.GetURL(),
			JpegThumbnail:    b64(loc.GetJPEGThumbnail()),
		}
	} else if live := m.GetLiveLocationMessage(); live != nil {
		messageType = "liveLocationMessage"
		ci = live.GetContextInfo()
		raw.LiveLocationMessage = &WookLiveLocationMessageRaw{
			DegreesLatitude:              live.GetDegreesLatitude(),
			DegreesLongitude:             live.GetDegreesLongitude(),
			AccuracyInMeters:             live.GetAccuracyInMeters(),
			SpeedInMps:                   live.GetSpeedInMps(),
			DegreesClockwiseFromMagNorth: live.GetDegreesClockwiseFromMagneticNorth(),
			Caption:                      live.GetCaption(),
			SequenceNumber:               live.GetSequenceNumber(),
			TimeOffset:                   live.GetTimeOffset(),
			JpegThumbnail:                b64(live.GetJPEGThumbnail()),
		}
	} else if poll := m.GetPollCreationMessage(); poll != nil {
		messageType = "pollCreationMessage"
		ci = poll.GetContextInfo()
		options := make([]WookPollOption, 0, len(poll.GetOptions()))
		for _, opt := range poll.GetOptions() {
			options = append(options, WookPollOption{OptionName: opt.GetOptionName()})
		}
		raw.PollCreationMessage = &WookPollCreationMessageRaw{
			Name:                   poll.GetName(),
			Options:                options,
			SelectableOptionsCount: poll.GetSelectableOptionsCount(),
		}
	} else if poll := m.GetPollCreationMessageV3(); poll != nil {
		messageType = "pollCreationMessageV3"

		ci = poll.GetContextInfo()

		options := make([]WookPollOption, 0, len(poll.GetOptions()))
		for _, opt := range poll.GetOptions() {
			options = append(options, WookPollOption{
				OptionName: opt.GetOptionName(),
			})
		}

		raw.PollCreationMessage = &WookPollCreationMessageRaw{
			Name:                   poll.GetName(),
			Options:                options,
			SelectableOptionsCount: poll.GetSelectableOptionsCount(),
		}

	} else if pollUp := m.GetPollUpdateMessage(); pollUp != nil {
		messageType = "pollUpdateMessage"
		updKey := &WookKey{}
		if k := pollUp.GetPollCreationMessageKey(); k != nil {
			updKey.RemoteJid = k.GetRemoteJID()
			updKey.FromMe = k.GetFromMe()
			updKey.Id = k.GetID()
			updKey.Participant = k.GetParticipant()
		}
		raw.PollUpdateMessage = &WookPollUpdateMessageRaw{
			PollCreationMessageKey: updKey,
			SenderTimestampMs:      i64(pollUp.GetSenderTimestampMS()),
			Vote: &WookPollVote{
				EncPayload: b64(pollUp.GetVote().GetEncPayload()),
				EncIv:      b64(pollUp.GetVote().GetEncIV()),
			},
		}
	} else if ptv := m.GetPtvMessage(); ptv != nil {
		messageType = "ptvMessage"
		ci = ptv.GetContextInfo()
		raw.PtvMessage = &WookPtvMessageRaw{
			Url:           ptv.GetURL(),
			Mimetype:      ptv.GetMimetype(),
			FileSha256:    b64(ptv.GetFileSHA256()),
			FileLength:    u64(ptv.GetFileLength()),
			Seconds:       ptv.GetSeconds(),
			MediaKey:      b64(ptv.GetMediaKey()),
			FileEncSha256: b64(ptv.GetFileEncSHA256()),
			DirectPath:    ptv.GetDirectPath(),
			JpegThumbnail: b64(ptv.GetJPEGThumbnail()),
		}
	} else if conv := strings.TrimSpace(m.GetConversation()); conv != "" {
		messageType = "conversation"
		raw.Conversation = conv
	} else if et := m.GetExtendedTextMessage(); et != nil && len(et.GetText()) > 0 {
		messageType = "conversation"
		raw.Conversation = et.GetText()
		ci = et.GetContextInfo()
	} else if ec := m.GetEncCommentMessage(); ec != nil {
		messageType = "encCommentMessage"
		raw.EncCommentMessage = &WookEncCommentMessageRaw{
			EncPayload: b64(ec.GetEncPayload()),
			EncIv:      b64(ec.GetEncIV()),
		}
		if targetKey := ec.GetTargetMessageKey(); targetKey != nil {
			raw.EncCommentMessage.TargetMessageKey = &WookKey{
				RemoteJid:   targetKey.GetRemoteJID(),
				FromMe:      targetKey.GetFromMe(),
				Id:          targetKey.GetID(),
				Participant: targetKey.GetParticipant(),
			}
		}
	}

	// Everything the branches above did not map is still forwarded verbatim via
	// the protojson fallback, and the type is derived from the protobuf field
	// name so consumers see e.g. "templateMessage" instead of "unknown".
	raw.Fallback = buildRawFallback(m)
	if messageType == "" {
		messageType = firstContentKey(raw.Fallback)
		if messageType == "" {
			messageType = "unknown"
		}
	}

	if ci == nil {
		ci = contextInfoOf(m)
	}

	return messageType, raw, ci
}

// contextInfoOf digs the ContextInfo out of a message whose type parseWAMessage
// does not map explicitly, so quoted messages, mentions and ad replies keep
// working for those types too.
func contextInfoOf(m *waE2E.Message) *waE2E.ContextInfo {
	switch {
	case m.GetTemplateMessage() != nil:
		return m.GetTemplateMessage().GetContextInfo()
	case m.GetTemplateButtonReplyMessage() != nil:
		return m.GetTemplateButtonReplyMessage().GetContextInfo()
	case m.GetButtonsMessage() != nil:
		return m.GetButtonsMessage().GetContextInfo()
	case m.GetListMessage() != nil:
		return m.GetListMessage().GetContextInfo()
	case m.GetInteractiveMessage() != nil:
		return m.GetInteractiveMessage().GetContextInfo()
	case m.GetInteractiveResponseMessage() != nil:
		return m.GetInteractiveResponseMessage().GetContextInfo()
	case m.GetOrderMessage() != nil:
		return m.GetOrderMessage().GetContextInfo()
	case m.GetProductMessage() != nil:
		return m.GetProductMessage().GetContextInfo()
	case m.GetGroupInviteMessage() != nil:
		return m.GetGroupInviteMessage().GetContextInfo()
	case m.GetEventMessage() != nil:
		return m.GetEventMessage().GetContextInfo()
	case m.GetPollCreationMessageV2() != nil:
		return m.GetPollCreationMessageV2().GetContextInfo()
	case m.GetRequestPhoneNumberMessage() != nil:
		return m.GetRequestPhoneNumberMessage().GetContextInfo()
	default:
		return nil
	}
}

// collectHistoryContacts reads the contacts of a history blob (store lookups
// only, no network); attachContactPics then fetches their photos.
func (s *Whatsmiau) collectHistoryContacts(id string, event []*waHistorySync.Pushname, conversations []*waHistorySync.Conversation) map[string]WookContact {
	resultMap := make(map[string]WookContact)
	for _, pushName := range event {

		if len(pushName.GetPushname()) == 0 {
			continue
		}

		if dt := strings.Split(pushName.GetPushname(), "@"); len(dt) == 2 && (dt[1] == "g.us" || dt[1] == "s.whatsapp.net") {
			return nil
		}

		jid, err := types.ParseJID(pushName.GetID())
		if err != nil {
			zap.L().Error("failed to parse jid", zap.String("pushname", pushName.GetPushname()))
			return nil
		}

		jidParsed, lid := s.GetJidLid(context.Background(), id, jid)

		resultMap[jidParsed] = WookContact{
			RemoteJid:  jidParsed,
			PushName:   pushName.GetPushname(),
			InstanceId: id,
			RemoteLid:  lid,
		}
	}

	for _, conversation := range conversations {
		name := conversation.GetName()
		if len(name) == 0 {
			name = conversation.GetDisplayName()
		}
		if len(name) == 0 {
			name = conversation.GetUsername()
		}
		if len(name) == 0 {
			continue
		}
		if dt := strings.Split(name, "@"); len(dt) == 2 && (dt[1] == "g.us" || dt[1] == "s.whatsapp.net") {
			return nil
		}

		jid, err := types.ParseJID(conversation.GetID())
		if err != nil {
			zap.L().Error("failed to parse jid", zap.String("name", conversation.GetName()))
			return nil
		}
		jidParsed, lid := s.GetJidLid(context.Background(), id, jid)
		// A conversa do histórico carrega o telefone junto do LID; o mapa do
		// store pode ainda não tê-lo, e sem ele o CRM recebe um LID puro.
		if strings.HasSuffix(jidParsed, "@lid") {
			if pn, err := types.ParseJID(conversation.GetPnJID()); err == nil && pn.Server == types.DefaultUserServer {
				jidParsed = pn.ToNonAD().String()
			}
		}

		resultMap[conversation.GetID()] = WookContact{
			RemoteJid:  jidParsed,
			PushName:   name,
			InstanceId: id,
			RemoteLid:  lid,
		}
	}

	return resultMap
}

func (s *Whatsmiau) attachContactPics(id string, contacts map[string]WookContact) WookContactUpsertData {
	var result []WookContact
	for _, c := range contacts {
		jid, err := types.ParseJID(c.RemoteJid)
		if err != nil {
			continue
		}

		url, b64Pic, err := s.getPic(id, jid)
		if err != nil {
			zap.L().Error("failed to get pic", zap.Error(err))
		}

		picUrl, err := s.uploadPic(context.Background(), jid.ToNonAD().String(), b64Pic)
		if err != nil {
			zap.L().Error("failed to upload pic", zap.Error(err))
		} else {
			url = picUrl
		}

		c.ProfilePicUrl = url
		c.Base64Pic = b64Pic
		result = append(result, c)
	}

	return result
}

func (s *Whatsmiau) convertEventMessage(id string, instance *models.Instance, evt *events.Message) *WookMessageData {
	// This budget covers downloading the attachment from the CDN and pushing it
	// to storage, so it scales with the file, not with the conversion. The old
	// fixed 60s silently dropped the media of anything large.
	timeout := env.Env.MediaEventTimeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, c := context.WithTimeout(context.Background(), timeout)
	defer c()

	if evt == nil || evt.Message == nil {
		zap.L().Error("dropping message: empty message payload", zap.String("instance", id))
		return nil
	}

	client, ok := s.clients.Load(id)
	if !ok {
		// Mensagem chegou para uma instância que já saiu do mapa (logout,
		// reconexão em curso). Sem cliente não há como resolver JID/LID nem
		// baixar mídia — a mensagem morre aqui, então precisa aparecer no log
		// com o id, senão vira "sumiu" sem rastro.
		zap.L().Error("dropping message: no client for instance",
			zap.String("instance", id),
			zap.String("message_id", evt.Info.ID),
			zap.String("chat", evt.Info.Chat.String()))
		return nil
	}

	jid, lid := s.GetJidLid(ctx, id, evt.Info.Chat)
	senderJid, _ := s.GetJidLid(ctx, id, evt.Info.Sender)

	// Always unwrap to work with the real content
	e := evt.UnwrapRaw()
	m := e.Message

	// Build the key
	addressingMode := "lid"
	if lid == "" {
		addressingMode = "jid"
	}
	key := &WookKey{
		RemoteJid:      jid,
		RemoteLid:      lid,
		FromMe:         e.Info.IsFromMe,
		Id:             e.Info.ID,
		Participant:    senderJid,
		AddressingMode: addressingMode,
	}

	// Determine status
	status := "received"
	if e.Info.IsFromMe {
		status = "sent"
	}

	// Timestamp
	ts := e.Info.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}

	// Convert the WA protobuf message into our internal raw structure
	messageType, raw, ci := s.parseWAMessage(m)

	// Store poll creation options in Redis for later vote decryption
	if raw.PollCreationMessage != nil {
		chatJid := e.Info.Chat.ToNonAD().String()
		cacheKey := "poll:cache:" + chatJid + ":" + e.Info.ID
		entry := PollCreationEntry{
			Options:   make([]PollOptionHash, len(raw.PollCreationMessage.Options)),
			CreatedAt: time.Now(),
		}
		for i, opt := range raw.PollCreationMessage.Options {
			hash := sha256.Sum256([]byte(opt.OptionName))
			entry.Options[i] = PollOptionHash{Name: opt.OptionName, Hash: hash}
		}
		if data, err := json.Marshal(entry); err == nil {
			if err := services.Redis().Set(context.Background(), cacheKey, data, 7*24*time.Hour).Err(); err != nil {
				zap.L().Error("failed to store poll creation in redis",
					zap.Error(err),
					zap.String("cache_key", cacheKey))
			}
		} else {
			zap.L().Error("failed to marshal poll creation entry",
				zap.Error(err),
				zap.String("cache_key", cacheKey))
		}
	}

	// Mídia recém-chegada quase sempre ainda está no CDN, mas o worker pode
	// processar a mensagem bem depois dela (fila represada, restart). Aí o
	// aparelho é a única fonte restante.
	mediaRetry := &MediaRetryTarget{
		MessageID: e.Info.ID,
		Chat:      e.Info.Chat,
		Sender:    e.Info.Sender,
		FromMe:    e.Info.IsFromMe,
	}

	// Upload media (URL / Base64) when needed
	switch messageType {
	case "imageMessage":
		if img := m.GetImageMessage(); img != nil {
			raw.MediaURL, raw.Base64 = s.uploadMessageFile(ctx, id, instance, client, img, img.GetMimetype(), "", mediaRetry)
		}
	case "audioMessage":
		if aud := m.GetAudioMessage(); aud != nil {
			raw.MediaURL, raw.Base64 = s.uploadMessageFile(ctx, id, instance, client, aud, aud.GetMimetype(), "", mediaRetry)
		}
	case "documentMessage":
		if doc := m.GetDocumentMessage(); doc != nil {
			raw.MediaURL, raw.Base64 = s.uploadMessageFile(ctx, id, instance, client, doc, doc.GetMimetype(), doc.GetFileName(), mediaRetry)
		}
	case "videoMessage":
		if vid := m.GetVideoMessage(); vid != nil {
			raw.MediaURL, raw.Base64 = s.uploadMessageFile(ctx, id, instance, client, vid, vid.GetMimetype(), "", mediaRetry)
		}
	case "stickerMessage":
		if st := m.GetStickerMessage(); st != nil {
			raw.MediaURL, raw.Base64 = s.uploadMessageFile(ctx, id, instance, client, st, st.GetMimetype(), "", mediaRetry)
		}
	case "ptvMessage":
		if ptv := m.GetPtvMessage(); ptv != nil {
			raw.MediaURL, raw.Base64 = s.uploadMessageFile(ctx, id, instance, client, ptv, ptv.GetMimetype(), "", mediaRetry)
		}
	}

	// Map MessageContextInfo (quoted, mentions, disappearing mode, external ad reply)
	var messageContext WookMessageContextInfo
	if ci != nil {
		messageContext.EphemeralSettingTimestamp = i64(ci.GetEphemeralSettingTimestamp())
		messageContext.StanzaId = ci.GetStanzaID()
		messageContext.Participant = ci.GetParticipant()
		messageContext.Expiration = int(ci.GetExpiration())
		messageContext.MentionedJid = ci.GetMentionedJID()
		messageContext.NonJidMentions = int(ci.GetNonJIDMentions())
		messageContext.ConversionSource = ci.GetConversionSource()
		messageContext.ConversionData = b64(ci.GetConversionData())
		messageContext.ConversionDelaySeconds = int(ci.GetConversionDelaySeconds())
		messageContext.EntryPointConversionSource = ci.GetEntryPointConversionSource()
		messageContext.EntryPointConversionApp = ci.GetEntryPointConversionApp()
		messageContext.EntryPointConversionDelaySeconds = int(ci.GetEntryPointConversionDelaySeconds())
		messageContext.TrustBannerAction = ci.GetTrustBannerAction()

		if dm := ci.GetDisappearingMode(); dm != nil {
			messageContext.DisappearingMode = &ContextInfoDisappearingMode{
				Initiator:     dm.GetInitiator().String(),
				Trigger:       dm.GetTrigger().String(),
				InitiatedByMe: dm.GetInitiatedByMe(),
			}
		}

		if ear := ci.GetExternalAdReply(); ear != nil {
			messageType = "conversation"
			messageContext.ExternalAdReply = &WookMessageContextInfoExternalAdReply{
				Title:                 ear.GetTitle(),
				Body:                  ear.GetBody(),
				MediaType:             ear.GetMediaType().String(),
				ThumbnailUrl:          ear.GetThumbnailURL(),
				Thumbnail:             b64(ear.GetThumbnail()),
				SourceType:            ear.GetSourceType(),
				SourceId:              ear.GetSourceID(),
				SourceUrl:             ear.GetSourceURL(),
				ContainsAutoReply:     ear.GetContainsAutoReply(),
				RenderLargerThumbnail: ear.GetRenderLargerThumbnail(),
				ShowAdAttribution:     ear.GetShowAdAttribution(),
				CtwaClid:              ear.GetCtwaClid(),
			}
		}

		if qm := ci.GetQuotedMessage(); qm != nil {
			_, qmRaw, _ := s.parseWAMessage(qm)
			messageContext.QuotedMessage = qmRaw
		}
	}

	// Decrypt poll vote and build pollUpdates
	var pollUpdates []WookPollUpdate
	if raw.PollUpdateMessage != nil && raw.PollUpdateMessage.PollCreationMessageKey != nil {
		chatJid := e.Info.Chat.ToNonAD().String()
		origMsgID := raw.PollUpdateMessage.PollCreationMessageKey.Id
		cacheKey := "poll:cache:" + chatJid + ":" + origMsgID

		if decrypted, err := client.DecryptPollVote(ctx, evt); err == nil && decrypted != nil {
			selectedHashes := decrypted.GetSelectedOptions()

			data, err := services.Redis().Get(context.Background(), cacheKey).Bytes()
			if err == nil {
				var entry PollCreationEntry
				if err := json.Unmarshal(data, &entry); err == nil {
					for _, selectedHash := range selectedHashes {
						for _, opt := range entry.Options {
							if bytes.Equal(selectedHash, opt.Hash[:]) {
								raw.PollUpdateMessage.Vote.SelectedOptions = append(
									raw.PollUpdateMessage.Vote.SelectedOptions,
									opt.Name,
								)
								pollUpdates = append(pollUpdates, WookPollUpdate{
									Name:   opt.Name,
									Voters: []string{senderJid},
								})
								break
							}
						}
					}
				} else {
					zap.L().Error("failed to unmarshal poll creation entry",
						zap.Error(err),
						zap.String("cache_key", cacheKey),
						zap.String("instance_id", id))
				}
			} else if err == redis.Nil {
				zap.L().Warn("poll creation entry not found in redis",
					zap.String("cache_key", cacheKey),
					zap.String("instance_id", id))
			} else {
				zap.L().Error("failed to get poll creation from redis",
					zap.Error(err),
					zap.String("cache_key", cacheKey),
					zap.String("instance_id", id))
			}
		} else if err != nil {
			zap.L().Error("failed to decrypt poll vote",
				zap.Error(err),
				zap.String("instance_id", id))
		}
	}

	return &WookMessageData{
		Key:              key,
		PushName:         strings.TrimSpace(e.Info.PushName),
		Status:           status,
		Message:          raw,
		ContextInfo:      &messageContext,
		MessageType:      messageType,
		MessageTimestamp: int(ts.Unix()),
		InstanceId:       id,
		Source:           "whatsapp",
		PollUpdates:      pollUpdates,
	}
}

// receiptStatus traduz um receipt do whatsmeow no status do webhook. O segundo
// retorno diz se o evento deve ser emitido.
//
// Receipts com IsFromMe são emitidos pela PRÓPRIA conta e falam das mensagens
// que NÓS lemos — inclusive o "chat lido" que o WhatsApp gera no instante em que
// enviamos algo. Propagá-los marcava a mensagem recém-enviada como LIDA em menos
// de um segundo, sem o destinatário ter aberto nada. O ack de uma mensagem
// enviada só pode mudar por receipt de quem a recebeu.
func receiptStatus(evt *events.Receipt) (WookMessageUpdateStatus, bool) {
	if evt.IsFromMe {
		return "", false
	}

	switch evt.Type {
	case types.ReceiptTypeRead:
		return MessageStatusRead, true
	case types.ReceiptTypeDelivered:
		return MessageStatusDeliveryAck, true
	default:
		// Inclui read-self (leitura nossa em outro device), sender (entrega aos
		// nossos próprios dispositivos), retry, played e os de erro.
		return "", false
	}
}

func (s *Whatsmiau) convertEventReceipt(id string, evt *events.Receipt) []WookMessageUpdateData {
	status, ok := receiptStatus(evt)
	if !ok {
		return nil
	}

	chatJid, chatLid := s.GetJidLid(context.Background(), id, evt.Chat)
	participantJid, _ := s.GetJidLid(context.Background(), id, evt.Sender)

	var result []WookMessageUpdateData
	for _, messageID := range evt.MessageIDs {
		result = append(result, WookMessageUpdateData{
			MessageId:   messageID,
			KeyId:       messageID,
			RemoteJid:   chatJid,
			RemoteLid:   chatLid,
			FromMe:      evt.IsFromMe,
			Participant: participantJid,
			Status:      status,
			InstanceId:  id,
		})
	}

	return result
}

func (s *Whatsmiau) uploadMessageFile(ctx context.Context, instanceID string, instance *models.Instance, client *whatsmeow.Client, fileMessage whatsmeow.DownloadableMessage, mimetype, fileName string, mediaRetry *MediaRetryTarget) (string, string) {
	var (
		urlResult string
		ext       string
	)

	tmpFile, err := os.CreateTemp("", "file-*")
	if err != nil {
		panic(err)
	}

	// Remover sem fechar deixava o descritor aberto até o finalizador do GC —
	// um por mídia recebida.
	defer closeAndRemove(tmpFile)
	if err := s.downloadToFileWithRetry(ctx, instanceID, client, fileMessage, tmpFile, mediaRetry); err != nil {
		zap.L().Error("failed to download media",
			zap.String("instance", instanceID),
			zap.String("mimetype", mimetype),
			zap.Bool("gone", errors.Is(err, ErrMediaGone)),
			zap.Error(err))
		return "", ""
	}

	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		zap.L().Error("failed to seek image", zap.Error(err))
	}

	ext = extractExtFromFile(fileName, mimetype, tmpFile)

	// O storage vem primeiro porque é ele que decide se o base64 é necessário.
	// O arquivo é entregue como io.Reader, então sobe em streaming: em nenhum
	// momento ele existe inteiro na memória.
	if s.fileStorage != nil && shouldSaveMedia(instance) {
		if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
			zap.L().Error("failed to seek media file", zap.Error(err))
		}

		urlResult, _, err = s.fileStorage.Upload(ctx, mediaObjectName(instanceID, uuid.NewString(), ext), mimetype, tmpFile)
		if err != nil {
			zap.L().Error("failed to upload media to storage",
				zap.String("instance", instanceID),
				zap.String("mimetype", mimetype),
				zap.Error(err))
		}
	}

	// Com URL no evento o base64 é peso morto: o consumidor lê a URL e ignora o
	// resto. É também o que a evolution faz — ela só embute base64 quando não
	// conseguiu produzir uma URL pública.
	if urlResult != "" {
		return urlResult, ""
	}

	if instance.Webhook.Base64 == nil || !*instance.Webhook.Base64 {
		return "", ""
	}

	// Uma falha ao medir não invalida o download, mas sem o tamanho não dá para
	// decidir pelo inline com segurança.
	size := int64(-1)
	if measured, err := tmpFile.Seek(0, io.SeekEnd); err != nil {
		zap.L().Error("failed to measure media file", zap.Error(err))
	} else {
		size = measured
	}

	if !canInlineBase64(size) {
		// Base64 infla o arquivo em 33%: embutir um PDF de 80 MB gera um corpo
		// de ~107 MB, que estoura o limite de JSON do consumidor e trava a fila
		// de eventos inteira. O consumidor busca sob demanda via
		// /chat/getBase64FromMediaMessage.
		zap.L().Info("media too large to inline in the webhook, consumer must fetch it on demand",
			zap.String("instance", instanceID),
			zap.String("mimetype", mimetype),
			zap.Int64("bytes", size),
			zap.Int64("limit", env.Env.WebhookBase64MaxBytes))
		return "", ""
	}

	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		zap.L().Error("failed to seek media file", zap.Error(err))
		return "", ""
	}

	data, err := io.ReadAll(tmpFile)
	if err != nil {
		zap.L().Error("failed to read media file", zap.Error(err))
		return "", ""
	}

	return "", base64.StdEncoding.EncodeToString(data)
}

// mediaObjectName monta o caminho do objeto no bucket. A instância entra no
// caminho porque o bucket é compartilhado entre serviços e conexões, e um nome
// só de UUID não diz de onde o arquivo veio quando é preciso auditar ou limpar.
func mediaObjectName(instanceID, id, ext string) string {
	name := id
	if ext != "" {
		name += "." + ext
	}
	if instanceID == "" {
		return name
	}
	return instanceID + "/" + name
}

func (s *Whatsmiau) uploadPic(ctx context.Context, waId, b64Data string) (string, error) {
	if s.fileStorage == nil {
		return "", nil
	}

	mimetype, ext, _, err := extractFromBase64(b64Data)
	if err != nil {
		return "", err
	}

	waIdTreated := strings.Split(waId, "@")

	urlResult, err := s.fileStorage.UploadBase64IfDontExists(ctx, waIdTreated[0]+"."+ext, mimetype, b64Data)
	if err != nil {
		zap.L().Error("failed to upload image", zap.Error(err))
		return "", err
	}

	return urlResult, nil
}

func (s *Whatsmiau) convertContact(id string, evt *events.Contact) *WookContact {
	url, b64Pic, err := s.getPic(id, evt.JID)
	if err != nil {
		zap.L().Error("failed to get pic", zap.Error(err))
	}

	name := evt.Action.GetFirstName()
	if name == "" {
		name = evt.Action.GetFullName()
	}
	if name == "" {
		name = evt.Action.GetUsername()
	}
	if name == "" {
		return nil
	}

	if dt := strings.Split(name, "@"); len(dt) == 2 && (dt[1] == "g.us" || dt[1] == "s.whatsapp.net") {
		return nil
	}

	picUrl, err := s.uploadPic(context.Background(), evt.JID.ToNonAD().String(), b64Pic)
	if err != nil {
		zap.L().Error("failed to upload pic", zap.Error(err))
	} else {
		url = picUrl
	}

	jid, lid := s.GetJidLid(context.Background(), id, evt.JID)
	return &WookContact{
		RemoteJid:     jid,
		RemoteLid:     lid,
		PushName:      name,
		ProfilePicUrl: url,
		InstanceId:    id,
		Base64Pic:     b64Pic,
	}
}

func (s *Whatsmiau) convertGroupInfo(id string, evt *events.GroupInfo) *WookContact {
	url, b64Pic, err := s.getPic(id, evt.JID)
	if err != nil {
		zap.L().Error("failed to get pic", zap.Error(err))
	}

	if evt.Name == nil || len(evt.Name.Name) == 0 {
		return nil
	}

	if dt := strings.Split(evt.Name.Name, "@"); len(dt) == 2 && (dt[1] == "g.us" || dt[1] == "s.whatsapp.net") {
		return nil
	}

	picUrl, err := s.uploadPic(context.Background(), evt.JID.ToNonAD().String(), b64Pic)
	if err != nil {
		zap.L().Error("failed to upload pic", zap.Error(err))
	} else {
		url = picUrl
	}

	jid, lid := s.GetJidLid(context.Background(), id, evt.JID)

	return &WookContact{
		RemoteJid:     jid,
		PushName:      evt.Name.Name,
		ProfilePicUrl: url,
		InstanceId:    id,
		RemoteLid:     lid,
		Base64Pic:     b64Pic,
	}
}

func (s *Whatsmiau) convertPushName(id string, evt *events.PushName) *WookContact {
	url, b64Pic, err := s.getPic(id, evt.JID)
	if err != nil {
		zap.L().Error("failed to get pic", zap.Error(err))
	}

	name := evt.NewPushName
	if len(name) == 0 {
		name = evt.OldPushName
	}

	if name == "" {
		return nil
	}

	if dt := strings.Split(name, "@"); len(dt) == 2 && (dt[1] == "g.us" || dt[1] == "s.whatsapp.net") {
		return nil
	}

	picUrl, err := s.uploadPic(context.Background(), evt.JID.ToNonAD().String(), b64Pic)
	if err != nil {
		zap.L().Error("failed to upload pic", zap.Error(err))
	} else {
		url = picUrl
	}

	jid, lid := s.GetJidLid(context.Background(), id, evt.JID)

	return &WookContact{
		RemoteJid:     jid,
		PushName:      evt.NewPushName,
		InstanceId:    id,
		ProfilePicUrl: url,
		RemoteLid:     lid,
		Base64Pic:     b64Pic,
	}
}

func (s *Whatsmiau) convertPicture(id string, evt *events.Picture) *WookContact {
	url, b64Pic, err := s.getPic(id, evt.JID)
	if err != nil {
		zap.L().Error("failed to get pic", zap.Error(err))
	}

	if len(url) <= 0 {
		return nil
	}

	picUrl, err := s.uploadPic(context.Background(), evt.JID.ToNonAD().String(), b64Pic)
	if err != nil {
		zap.L().Error("failed to upload pic", zap.Error(err))
	} else {
		url = picUrl
	}

	jid, lid := s.GetJidLid(context.Background(), id, evt.JID)

	return &WookContact{
		RemoteJid:     jid,
		InstanceId:    id,
		Base64Pic:     b64Pic,
		ProfilePicUrl: url,
		RemoteLid:     lid,
	}
}

func (s *Whatsmiau) convertBusinessName(id string, evt *events.BusinessName) *WookContact {
	url, b64Pic, err := s.getPic(id, evt.JID)
	if err != nil {
		zap.L().Error("failed to get pic", zap.Error(err))
	}

	name := evt.NewBusinessName
	if name == "" {
		name = evt.OldBusinessName
	}
	if name == "" && evt.Message != nil {
		name = evt.Message.PushName
	}
	if name == "" && evt.Message != nil && evt.Message.VerifiedName != nil && evt.Message.VerifiedName.Details != nil {
		name = evt.Message.VerifiedName.Details.GetVerifiedName()
	}

	if dt := strings.Split(name, "@"); len(dt) == 2 && (dt[1] == "g.us" || dt[1] == "s.whatsapp.net") {
		return nil
	}

	picUrl, err := s.uploadPic(context.Background(), evt.JID.ToNonAD().String(), b64Pic)
	if err != nil {
		zap.L().Error("failed to upload pic", zap.Error(err))
	} else {
		url = picUrl
	}

	jid, lid := s.GetJidLid(context.Background(), id, evt.JID)

	return &WookContact{
		RemoteJid:     jid,
		InstanceId:    id,
		Base64Pic:     b64Pic,
		ProfilePicUrl: url,
		PushName:      name,
		RemoteLid:     lid,
	}
}

func (s *Whatsmiau) getPic(id string, jid types.JID) (string, string, error) {
	client, ok := s.clients.Load(id)
	if !ok || client == nil {
		zap.L().Warn("no client for event", zap.String("id", id))
		return "", "", fmt.Errorf("no client for event %s", id)
	}

	if !client.IsConnected() {
		zap.L().Warn("client not connected, skipping getPic", zap.String("id", id))
		return "", "", fmt.Errorf("client not connected for %s", id)
	}

	pic, err := client.GetProfilePictureInfo(context.TODO(), jid, &whatsmeow.GetProfilePictureParams{
		Preview:     true,
		IsCommunity: false,
	})
	if err != nil {
		return "", "", nil
	}

	if pic == nil {
		return "", "", err
	}

	res, err := s.httpClient.Get(pic.URL)
	if err != nil {
		zap.L().Error("get profile picture error", zap.String("id", id), zap.Error(err))
		return "", "", err
	}

	picRaw, err := io.ReadAll(res.Body)
	if err != nil {
		zap.L().Error("get profile picture error", zap.String("id", id), zap.Error(err))
		return "", "", err
	}

	return pic.URL, base64.StdEncoding.EncodeToString(picRaw), nil
}
