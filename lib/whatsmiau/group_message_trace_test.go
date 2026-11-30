package whatsmiau

import (
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/verbeux-ai/whatsmiau/models"
)

func observeGroupTrace(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zapcore.InfoLevel)
	restore := zap.ReplaceGlobals(zap.New(core))
	t.Cleanup(restore)
	return logs
}

func groupTraceService() *Whatsmiau {
	service := &Whatsmiau{
		clients: xsync.NewMap[string, *whatsmeow.Client](),
		emitter: make(chan emitter, 1),
	}
	service.clients.Store("instance-1", &whatsmeow.Client{})
	return service
}

func groupTextEvent(chat types.JID, isGroup bool) *events.Message {
	text := "oi"
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    chat,
				Sender:  types.NewJID("5511888888888", types.DefaultUserServer),
				IsGroup: isGroup,
			},
			ID:        "msg-1",
			Type:      "text",
			Timestamp: time.Date(2026, time.November, 24, 10, 42, 0, 0, time.UTC),
		},
		Message: &waE2E.Message{Conversation: &text},
	}
}

func groupTraceOutcomes(logs *observer.ObservedLogs) []string {
	var outcomes []string
	for _, entry := range logs.FilterMessage("group message received").All() {
		outcomes = append(outcomes, entry.ContextMap()["outcome"].(string))
	}
	return outcomes
}

func TestGroupMessageTraceRecordsOutcome(t *testing.T) {
	groupJID := types.NewJID("120363000000000000", types.GroupServer)
	yes := true

	tests := []struct {
		name     string
		instance *models.Instance
		expected string
	}{
		{
			name: "forwarded to the webhook",
			instance: &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{
				Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"},
			}},
			expected: groupMessageForwarded,
		},
		{
			name: "webhook does not subscribe to messages",
			instance: &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{
				Url: "https://webhook.example", Events: []string{"CONNECTION_UPDATE"},
			}},
			expected: groupMessageWebhookEventOff,
		},
		{
			name: "instance ignores groups",
			instance: &models.Instance{ID: "instance-1", GroupsIgnore: &yes, Webhook: models.InstanceWebhook{
				Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"},
			}},
			expected: groupMessageGroupsIgnored,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := observeGroupTrace(t)
			service := groupTraceService()

			event := groupTextEvent(groupJID, true)
			service.handleMessageEvent("instance-1", tt.instance, event, webhookEventMap(tt.instance.Webhook.Events))

			outcomes := groupTraceOutcomes(logs)
			if len(outcomes) != 1 || outcomes[0] != tt.expected {
				t.Fatalf("expected one trace with outcome %q, got %v", tt.expected, outcomes)
			}
			entry := logs.FilterMessage("group message received").All()[0].ContextMap()
			if entry["message_id"] != "msg-1" || entry["chat"] != groupJID.String() {
				t.Fatalf("trace must identify the message, got %v", entry)
			}
		})
	}
}

func TestGroupMessageTraceSkipsDirectChats(t *testing.T) {
	logs := observeGroupTrace(t)
	service := groupTraceService()
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{
		Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"},
	}}

	event := groupTextEvent(types.NewJID("5511999999999", types.DefaultUserServer), false)
	service.handleMessageEvent("instance-1", instance, event, webhookEventMap(instance.Webhook.Events))

	if outcomes := groupTraceOutcomes(logs); len(outcomes) != 0 {
		t.Fatalf("direct chats are not traced, got %v", outcomes)
	}
}

func TestGroupMessageTraceRecordsSkippedProtocolMessage(t *testing.T) {
	logs := observeGroupTrace(t)
	service := groupTraceService()
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{
		Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"},
	}}

	event := groupTextEvent(types.NewJID("120363000000000000", types.GroupServer), true)
	protocolType := waE2E.ProtocolMessage_EPHEMERAL_SETTING
	event.Message = &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: &protocolType}}
	service.handleMessageEvent("instance-1", instance, event, webhookEventMap(instance.Webhook.Events))

	outcomes := groupTraceOutcomes(logs)
	if len(outcomes) != 1 || outcomes[0] != groupMessageSkippedProtocol+":EPHEMERAL_SETTING" {
		t.Fatalf("expected skipped protocol trace, got %v", outcomes)
	}
}
