package whatsmiau

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// A scheduled message reaches the device in two parts, possibly days apart: the
// encrypted envelope when the sender schedules it, and the key at the scheduled
// time. Both halves are written to the database before anything else is done
// with them, and leave it together once the message is delivered, so neither a
// restart nor a failed delivery loses the message.

const (
	scheduledKeyReveal = "reveal" // key for a message somebody else scheduled
	scheduledKeyPost   = "post"   // "your own scheduled message was sent" notice

	// scheduledQueryLimit bounds what one lookup loads. The ids it searches by
	// are chosen by the sender, who could repeat one in many envelopes.
	scheduledQueryLimit = 1000
)

// scheduledEnvelope is a held envelope, waiting for its key.
//
// The message id and the reveal key id are chosen by whoever sends the
// envelope, so they do not identify it on their own: the chat and the sender
// (as whatsmeow authenticated them) are part of the identity. Otherwise one
// contact could overwrite the envelope of another by repeating its ids.
type scheduledEnvelope struct {
	InstanceID  string
	RevealKeyID string
	MessageID   string
	ChatJID     string
	SenderJID   string
	FromMe      bool
	ScheduledAt int64  // unix seconds, 0 when the envelope did not say
	RevealKey   []byte // only on messages scheduled by this account
	Event       []byte // heldScheduledEvent as JSON
	CreatedAt   int64
}

// scheduledKey is a key, or a post notice. The chat and the sender are part of
// its identity for the same reason as in the envelope: members of a group can
// repeat each other's key ids.
type scheduledKey struct {
	InstanceID  string
	RevealKeyID string
	Kind        string
	ChatJID     string // as the notification named them; may be empty
	SenderJID   string
	RevealKey   []byte
	ScheduledAt int64 // unix seconds, 0 when the notification did not say
	NotifiedAt  int64 // when WhatsApp sent the notification
	CreatedAt   int64
}

// scheduledRef names the envelopes and keys that share a reveal key id.
type scheduledRef struct {
	InstanceID  string
	RevealKeyID string
}

// scheduledExpired names an envelope deleted for its age.
type scheduledExpired struct {
	InstanceID string
	MessageID  string
}

type scheduledStore interface {
	PutEnvelope(ctx context.Context, envelope *scheduledEnvelope) error
	EnvelopesByRevealKey(ctx context.Context, instanceID, revealKeyID string) ([]*scheduledEnvelope, error)
	EnvelopesByMessageID(ctx context.Context, instanceID, messageID string) ([]*scheduledEnvelope, error)
	HasEnvelope(ctx context.Context, envelope *scheduledEnvelope) (bool, error)
	// CountFromSender counts the envelopes held for a sender, leaving out the
	// message itself so that a repeated envelope is not taken for one more.
	CountFromSender(ctx context.Context, instanceID, senderJID, exceptMessageID string) (int, error)
	DeleteEnvelope(ctx context.Context, envelope *scheduledEnvelope) error
	// DeleteDelivered forgets a delivered envelope and the key that opened it
	// (nil when it came with the envelope) in one transaction. The key stays
	// while another envelope with the same reveal key id may still need it.
	DeleteDelivered(ctx context.Context, envelope *scheduledEnvelope, key *scheduledKey) error
	PutKey(ctx context.Context, key *scheduledKey) error
	KeysByRevealKey(ctx context.Context, instanceID, revealKeyID string) ([]*scheduledKey, error)
	// Ready lists, in order and starting after the given one, the envelopes
	// that may be delivered now: those with a stored key or post notice, and
	// those that came with their key and are due.
	Ready(ctx context.Context, now int64, after scheduledRef, limit int) ([]scheduledRef, error)
	// DeleteOlderThan returns the envelopes it deleted, even along with an error.
	DeleteOlderThan(ctx context.Context, createdBefore int64) ([]scheduledExpired, error)
}

type sqlScheduledStore struct {
	db *sql.DB
}

// newSQLScheduledStore creates the tables when they are missing. The statements
// are plain enough to run unchanged on Postgres and on SQLite.
func newSQLScheduledStore(ctx context.Context, db *sql.DB, dialect string) (*sqlScheduledStore, error) {
	if db == nil {
		return nil, errors.New("no database connection")
	}

	blob := "BLOB"
	if dialect == "postgres" {
		blob = "BYTEA"
	}

	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS whatsmiau_scheduled_envelopes (
			instance_id   TEXT    NOT NULL,
			reveal_key_id TEXT    NOT NULL,
			message_id    TEXT    NOT NULL,
			chat_jid      TEXT    NOT NULL,
			sender_jid    TEXT    NOT NULL,
			from_me       BOOLEAN NOT NULL,
			scheduled_at  BIGINT  NOT NULL,
			reveal_key    %[1]s,
			event         %[1]s   NOT NULL,
			created_at    BIGINT  NOT NULL,
			PRIMARY KEY (instance_id, reveal_key_id, message_id, chat_jid, sender_jid)
		)`, blob),
		`CREATE INDEX IF NOT EXISTS whatsmiau_scheduled_envelopes_message_idx
			ON whatsmiau_scheduled_envelopes (instance_id, message_id)`,
		`CREATE INDEX IF NOT EXISTS whatsmiau_scheduled_envelopes_sender_idx
			ON whatsmiau_scheduled_envelopes (instance_id, sender_jid)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS whatsmiau_scheduled_keys (
			instance_id   TEXT   NOT NULL,
			reveal_key_id TEXT   NOT NULL,
			kind          TEXT   NOT NULL,
			chat_jid      TEXT   NOT NULL,
			sender_jid    TEXT   NOT NULL,
			reveal_key    %[1]s,
			scheduled_at  BIGINT NOT NULL,
			notified_at   BIGINT NOT NULL,
			created_at    BIGINT NOT NULL,
			PRIMARY KEY (instance_id, reveal_key_id, kind, chat_jid, sender_jid)
		)`, blob),
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return nil, fmt.Errorf("failed to create scheduled message tables: %w", err)
		}
	}

	return &sqlScheduledStore{db: db}, nil
}

// nullableBytes stores "no key" as NULL. The driver would write an empty
// value otherwise, and COALESCE below would take it for a key.
func nullableBytes(value []byte) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

func (s *sqlScheduledStore) PutEnvelope(ctx context.Context, envelope *scheduledEnvelope) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO whatsmiau_scheduled_envelopes
			(instance_id, reveal_key_id, message_id, chat_jid, sender_jid, from_me, scheduled_at, reveal_key, event, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (instance_id, reveal_key_id, message_id, chat_jid, sender_jid) DO UPDATE SET
			from_me = excluded.from_me,
			scheduled_at = excluded.scheduled_at,
			reveal_key = COALESCE(excluded.reveal_key, whatsmiau_scheduled_envelopes.reveal_key),
			event = excluded.event`,
		envelope.InstanceID, envelope.RevealKeyID, envelope.MessageID, envelope.ChatJID, envelope.SenderJID,
		envelope.FromMe, envelope.ScheduledAt, nullableBytes(envelope.RevealKey), envelope.Event, envelope.CreatedAt)
	return err
}

const scheduledEnvelopeColumns = `instance_id, reveal_key_id, message_id, chat_jid, sender_jid, from_me, scheduled_at, reveal_key, event, created_at`

const scheduledEnvelopeIdentity = `instance_id = $1 AND reveal_key_id = $2 AND message_id = $3 AND chat_jid = $4 AND sender_jid = $5`

func (e *scheduledEnvelope) identity() []any {
	return []any{e.InstanceID, e.RevealKeyID, e.MessageID, e.ChatJID, e.SenderJID}
}

// queryEnvelopes returns the oldest first, so that envelopes repeating the id
// of a real one never push it past the limit.
func (s *sqlScheduledStore) queryEnvelopes(ctx context.Context, where string, args ...any) ([]*scheduledEnvelope, error) {
	rows, err := s.db.QueryContext(ctx,
		fmt.Sprintf(`SELECT %s FROM whatsmiau_scheduled_envelopes WHERE %s
			ORDER BY created_at, message_id, chat_jid, sender_jid LIMIT %d`, scheduledEnvelopeColumns, where, scheduledQueryLimit),
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var envelopes []*scheduledEnvelope
	for rows.Next() {
		var envelope scheduledEnvelope
		if err := rows.Scan(&envelope.InstanceID, &envelope.RevealKeyID, &envelope.MessageID,
			&envelope.ChatJID, &envelope.SenderJID, &envelope.FromMe, &envelope.ScheduledAt, &envelope.RevealKey, &envelope.Event, &envelope.CreatedAt); err != nil {
			return nil, err
		}
		envelopes = append(envelopes, &envelope)
	}
	return envelopes, rows.Err()
}

func (s *sqlScheduledStore) EnvelopesByRevealKey(ctx context.Context, instanceID, revealKeyID string) ([]*scheduledEnvelope, error) {
	return s.queryEnvelopes(ctx, `instance_id = $1 AND reveal_key_id = $2`, instanceID, revealKeyID)
}

func (s *sqlScheduledStore) EnvelopesByMessageID(ctx context.Context, instanceID, messageID string) ([]*scheduledEnvelope, error) {
	return s.queryEnvelopes(ctx, `instance_id = $1 AND message_id = $2`, instanceID, messageID)
}

func (s *sqlScheduledStore) HasEnvelope(ctx context.Context, envelope *scheduledEnvelope) (bool, error) {
	var count int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM whatsmiau_scheduled_envelopes WHERE `+scheduledEnvelopeIdentity, envelope.identity()...).Scan(&count)
	return count > 0, err
}

func (s *sqlScheduledStore) CountFromSender(ctx context.Context, instanceID, senderJID, exceptMessageID string) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM whatsmiau_scheduled_envelopes WHERE instance_id = $1 AND sender_jid = $2 AND message_id <> $3`,
		instanceID, senderJID, exceptMessageID).Scan(&count)
	return count, err
}

func (s *sqlScheduledStore) DeleteEnvelope(ctx context.Context, envelope *scheduledEnvelope) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM whatsmiau_scheduled_envelopes WHERE `+scheduledEnvelopeIdentity, envelope.identity()...)
	return err
}

func (s *sqlScheduledStore) DeleteDelivered(ctx context.Context, envelope *scheduledEnvelope, key *scheduledKey) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after the commit

	if _, err := tx.ExecContext(ctx,
		`DELETE FROM whatsmiau_scheduled_envelopes WHERE `+scheduledEnvelopeIdentity, envelope.identity()...); err != nil {
		return err
	}
	if key != nil {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM whatsmiau_scheduled_keys
			WHERE instance_id = $1 AND reveal_key_id = $2 AND kind = $3 AND chat_jid = $4 AND sender_jid = $5
				AND NOT EXISTS (
					SELECT 1 FROM whatsmiau_scheduled_envelopes e
					WHERE e.instance_id = $1 AND e.reveal_key_id = $2)`,
			key.InstanceID, key.RevealKeyID, key.Kind, key.ChatJID, key.SenderJID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqlScheduledStore) PutKey(ctx context.Context, key *scheduledKey) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO whatsmiau_scheduled_keys
			(instance_id, reveal_key_id, kind, chat_jid, sender_jid, reveal_key, scheduled_at, notified_at, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (instance_id, reveal_key_id, kind, chat_jid, sender_jid) DO UPDATE SET
			reveal_key = excluded.reveal_key,
			scheduled_at = excluded.scheduled_at,
			notified_at = excluded.notified_at`,
		key.InstanceID, key.RevealKeyID, key.Kind, key.ChatJID, key.SenderJID,
		nullableBytes(key.RevealKey), key.ScheduledAt, key.NotifiedAt, key.CreatedAt)
	return err
}

func (s *sqlScheduledStore) KeysByRevealKey(ctx context.Context, instanceID, revealKeyID string) ([]*scheduledKey, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT instance_id, reveal_key_id, kind, chat_jid, sender_jid, reveal_key, scheduled_at, notified_at, created_at
		FROM whatsmiau_scheduled_keys WHERE instance_id = $1 AND reveal_key_id = $2
		ORDER BY created_at, kind, chat_jid, sender_jid LIMIT %d`, scheduledQueryLimit),
		instanceID, revealKeyID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var keys []*scheduledKey
	for rows.Next() {
		var key scheduledKey
		if err := rows.Scan(&key.InstanceID, &key.RevealKeyID, &key.Kind, &key.ChatJID, &key.SenderJID,
			&key.RevealKey, &key.ScheduledAt, &key.NotifiedAt, &key.CreatedAt); err != nil {
			return nil, err
		}
		keys = append(keys, &key)
	}
	return keys, rows.Err()
}

func (s *sqlScheduledStore) Ready(ctx context.Context, now int64, after scheduledRef, limit int) ([]scheduledRef, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT e.instance_id, e.reveal_key_id
		FROM whatsmiau_scheduled_envelopes e
		WHERE (e.instance_id, e.reveal_key_id) > ($1, $2)
			AND ((NOT e.from_me AND e.reveal_key IS NOT NULL AND e.scheduled_at > 0 AND e.scheduled_at <= $3)
				OR EXISTS (
					SELECT 1 FROM whatsmiau_scheduled_keys k
					WHERE k.instance_id = e.instance_id AND k.reveal_key_id = e.reveal_key_id))
		ORDER BY e.instance_id, e.reveal_key_id LIMIT $4`,
		after.InstanceID, after.RevealKeyID, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var refs []scheduledRef
	for rows.Next() {
		var ref scheduledRef
		if err := rows.Scan(&ref.InstanceID, &ref.RevealKeyID); err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, rows.Err()
}

func (s *sqlScheduledStore) DeleteOlderThan(ctx context.Context, createdBefore int64) ([]scheduledExpired, error) {
	expired, err := s.deleteEnvelopesOlderThan(ctx, createdBefore)
	if err != nil {
		return expired, err
	}
	_, err = s.db.ExecContext(ctx,
		`DELETE FROM whatsmiau_scheduled_keys WHERE created_at < $1`, createdBefore)
	return expired, err
}

func (s *sqlScheduledStore) deleteEnvelopesOlderThan(ctx context.Context, createdBefore int64) ([]scheduledExpired, error) {
	rows, err := s.db.QueryContext(ctx,
		`DELETE FROM whatsmiau_scheduled_envelopes WHERE created_at < $1 RETURNING instance_id, message_id`, createdBefore)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var expired []scheduledExpired
	for rows.Next() {
		var envelope scheduledExpired
		if err := rows.Scan(&envelope.InstanceID, &envelope.MessageID); err != nil {
			return expired, err
		}
		expired = append(expired, envelope)
	}
	return expired, rows.Err()
}
