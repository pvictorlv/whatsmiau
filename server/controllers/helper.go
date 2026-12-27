package controllers

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/verbeux-ai/whatsmiau/lib/proxypool"
	"github.com/verbeux-ai/whatsmiau/lib/whatsmiau"
	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow"
	"github.com/verbeux-ai/whatsmiau/server/dto"
	"go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"
)

// sentTimestamp is the messageTimestamp of every send response: the second at
// which the WhatsApp server acknowledged the message, in seconds as the
// Evolution API answers it. An ack without a time gives 0, never our own clock,
// so the consumer can tell that WhatsApp did not say.
func sentTimestamp(at time.Time) int {
	if at.IsZero() {
		return 0
	}
	return int(at.Unix())
}

// isInstanceNotConnected reports whether err means "this instance has no live
// session here" instead of a real failure. Every lib/whatsmiau call starts with
// a lookup in the clients map and returns whatsmeow.ErrClientIsNil when the
// instance was never paired (or was logged out) on this node — a client-state
// condition, not a server bug. Answering 500 "client is nil" sends the consumer
// hunting for a bug where there is none.
func isInstanceNotConnected(err error) bool {
	return errors.Is(err, whatsmeow.ErrClientIsNil) || errors.Is(err, whatsmiau.ErrDeviceNotConnected)
}

// looksLikeGroupID reports whether a server-less recipient is a group id.
//
// Group ids are 18+ digit community ids (120363...) or the legacy
// "<creator>-<timestamp>" form. The Evolution API guesses the same way
// (`createJid`: >= 18 digits, or a dash), so a consumer that sends bare digits
// — as the CRM did for media — kept working there and broke here: the id went
// out as <id>@s.whatsapp.net and whatsmeow died on "no LID found ... from
// server". Assuming @s.whatsapp.net for something that cannot be a phone number
// is never right.
func looksLikeGroupID(number string) bool {
	if strings.Contains(number, "-") {
		return true
	}

	digits := 0
	for _, r := range number {
		if r < '0' || r > '9' {
			return false
		}
		digits++
	}

	return digits >= 18
}

func numberToJid(number string) (*types.JID, error) {
	splitNumber := strings.Split(number, "@")
	if len(splitNumber) != 2 {
		if looksLikeGroupID(number) {
			return parseGroupJID(number)
		}
		number += "@s.whatsapp.net"
	}

	// E.164 numbers are 8-15 digits including the country code. The previous
	// "< 12" bound only fit Brazilian numbers (55 + DDD + 8/9 = 12-13 digits)
	// and wrongly rejected valid shorter international numbers that already
	// carry their country prefix, e.g. US +1 (11 digits) and Spain +34 (11).
	if len(splitNumber[0]) < 8 {
		return nil, fmt.Errorf("invalid jid, put country prefix")
	}

	jid, err := types.ParseJID(number)
	if err != nil {
		return nil, fmt.Errorf("invalid jid (number)")
	}

	return &jid, nil
}

func parseGroupJID(input string) (*types.JID, error) {
	if input == "" {
		return nil, fmt.Errorf("group jid is required")
	}

	if !strings.Contains(input, "@") {
		input += "@" + types.GroupServer
	}

	jid, err := types.ParseJID(input)
	if err != nil {
		return nil, fmt.Errorf("invalid group jid: %w", err)
	}

	if jid.Server != types.GroupServer {
		return nil, fmt.Errorf("not a group jid: %s", jid.String())
	}

	return &jid, nil
}

// parseProxyURL delegates to the proxy pool parser so PROXY_ADDRESSES and
// PROXY_POOL_FILE accept exactly the same spellings, including IPv6 literals.
func parseProxyURL(proxyURL string) (*models.InstanceProxy, error) {
	proxy, err := proxypool.ParseURL(proxyURL)
	if err != nil {
		return nil, err
	}

	return &proxy, nil
}

// buildQuote monta a citação a partir da key e da mensagem citadas.
//
// O autor é o `participant` da key; numa DM a key do contato não o traz, e o
// autor é o próprio chat (`remoteJid`). Um autor ilegível não derruba o envio:
// a mensagem sai com a citação sem autor, em vez de não sair.
func buildQuote(q *dto.MessageRequestQuoted) (*whatsmiau.Quote, error) {
	if q == nil || len(q.Key.Id) == 0 {
		return nil, nil
	}

	quote := &whatsmiau.Quote{
		MessageID: q.Key.Id,
		Message:   q.Message.Text(),
	}

	author := q.Key.Participant
	if author == "" && !q.Key.FromMe {
		author = q.Key.RemoteJid
	}
	if author != "" {
		p, err := numberToJid(author)
		if err != nil {
			zap.L().Warn("quoted message author is not a valid JID, quoting without it",
				zap.String("author", author), zap.Error(err))
		} else {
			quote.Participant = p
		}
	}
	return quote, nil
}
