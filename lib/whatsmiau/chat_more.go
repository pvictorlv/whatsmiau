package whatsmiau

import (
	"errors"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"golang.org/x/net/context"
)

// UpdateBlockStatus bloqueia ou desbloqueia um contato (compatível com
// /chat/updateBlockStatus da Evolution API).
func (s *Whatsmiau) UpdateBlockStatus(ctx context.Context, instanceID string, jid types.JID, block bool) error {
	client, ok := s.clients.Load(instanceID)
	if !ok {
		return whatsmeow.ErrClientIsNil
	}

	action := events.BlocklistChangeActionUnblock
	if block {
		action = events.BlocklistChangeActionBlock
	}

	_, err := client.UpdateBlocklist(ctx, jid, action, "")
	return err
}

// SetPresence define a presença global da instância (available/unavailable),
// equivalente ao /instance/setPresence da Evolution API.
func (s *Whatsmiau) SetPresence(ctx context.Context, instanceID string, available bool) error {
	client, ok := s.clients.Load(instanceID)
	if !ok {
		return whatsmeow.ErrClientIsNil
	}

	state := types.PresenceUnavailable
	if available {
		state = types.PresenceAvailable
	}

	return client.SendPresence(ctx, state)
}

// ProfileInfo espelha o retorno do /chat/fetchProfile da Evolution API.
type ProfileInfo struct {
	Wuid         string `json:"wuid,omitempty"`
	Name         string `json:"name,omitempty"`
	NumberExists bool   `json:"numberExists"`
	Picture      string `json:"picture,omitempty"`
	Status       string `json:"status,omitempty"`
	IsBusiness   bool   `json:"isBusiness"`
	Email        string `json:"email,omitempty"`
	Description  string `json:"description,omitempty"`
	// Website é o primeiro site do perfil comercial (a Evolution devolve uma
	// string); a lista completa vai em Websites.
	Website  string   `json:"website,omitempty"`
	Websites []string `json:"websites,omitempty"`
	// Category é a primeira categoria do negócio; a lista completa vai em Categories.
	Category              string               `json:"category,omitempty"`
	Categories            []string             `json:"categories,omitempty"`
	Address               string               `json:"address,omitempty"`
	BusinessHoursTimeZone string               `json:"businessHoursTimeZone,omitempty"`
	BusinessHours         []ProfileBusinessDay `json:"businessHours,omitempty"`
}

// ProfileBusinessDay é uma linha da agenda de funcionamento do perfil comercial.
type ProfileBusinessDay struct {
	DayOfWeek string `json:"dayOfWeek"`
	Mode      string `json:"mode,omitempty"`
	OpenTime  string `json:"openTime,omitempty"`
	CloseTime string `json:"closeTime,omitempty"`
}

// businessExtras reúne o que o whatsmeow descarta ao interpretar o perfil
// comercial: <description> e <website> ficam direto sob <profile>.
type businessExtras struct {
	Description string
	Websites    []string
}

// extractBusinessExtras lê descrição e sites do nó <business_profile> bruto.
func extractBusinessExtras(node *waBinary.Node) businessExtras {
	var extras businessExtras
	if node == nil {
		return extras
	}
	profile := node.GetChildByTag("profile")
	if desc, ok := profile.GetChildByTag("description").Content.([]byte); ok {
		extras.Description = strings.TrimSpace(string(desc))
	}
	for _, child := range profile.GetChildren() {
		if child.Tag != "website" {
			continue
		}
		if raw, ok := child.Content.([]byte); ok {
			if site := strings.TrimSpace(string(raw)); site != "" {
				extras.Websites = append(extras.Websites, site)
			}
		}
	}
	return extras
}

// applyBusinessProfile copia o perfil comercial para a resposta do fetchProfile.
// Só mexe nos campos de negócio; campos vazios continuam omitidos no JSON.
func applyBusinessProfile(info *ProfileInfo, bp *types.BusinessProfile, extras businessExtras) {
	info.IsBusiness = true
	info.Description = extras.Description
	if len(extras.Websites) > 0 {
		info.Website = extras.Websites[0]
		info.Websites = extras.Websites
	}
	if bp == nil {
		return
	}
	info.Email = bp.Email
	info.Address = bp.Address
	for _, category := range bp.Categories {
		if category.Name == "" {
			continue
		}
		info.Categories = append(info.Categories, category.Name)
	}
	if len(info.Categories) > 0 {
		info.Category = info.Categories[0]
	}
	info.BusinessHoursTimeZone = bp.BusinessHoursTimeZone
	for _, day := range bp.BusinessHours {
		info.BusinessHours = append(info.BusinessHours, ProfileBusinessDay{
			DayOfWeek: day.DayOfWeek,
			Mode:      day.Mode,
			OpenTime:  day.OpenTime,
			CloseTime: day.CloseTime,
		})
	}
}

// fetchBusinessProfile faz a mesma consulta w:biz do whatsmeow.GetBusinessProfile,
// mas devolve também o nó bruto para extrair descrição e sites.
func fetchBusinessProfile(ctx context.Context, client *whatsmeow.Client, jid types.JID) (*types.BusinessProfile, businessExtras, error) {
	internals := client.DangerousInternals()
	resp, err := internals.SendIQ(ctx, whatsmeow.DangerousInfoQuery{
		Type:      whatsmeow.DangerousInfoQueryType("get"),
		To:        types.ServerJID,
		Namespace: "w:biz",
		Content: []waBinary.Node{{
			Tag:   "business_profile",
			Attrs: waBinary.Attrs{"v": "244"},
			Content: []waBinary.Node{{
				Tag:   "profile",
				Attrs: waBinary.Attrs{"jid": jid},
			}},
		}},
	})
	if err != nil {
		return nil, businessExtras{}, err
	}
	node, ok := resp.GetOptionalChildByTag("business_profile")
	if !ok {
		return nil, businessExtras{}, errors.New("business_profile missing in response")
	}
	bp, err := internals.ParseBusinessProfile(&node)
	if err != nil {
		return nil, businessExtras{}, err
	}
	return bp, extractBusinessExtras(&node), nil
}

// FetchProfile reúne nome, foto, status e dados de negócio de um contato.
func (s *Whatsmiau) FetchProfile(ctx context.Context, instanceID string, jid types.JID) (*ProfileInfo, error) {
	client, ok := s.clients.Load(instanceID)
	if !ok {
		return nil, whatsmeow.ErrClientIsNil
	}

	target := jid.ToNonAD()
	info := &ProfileInfo{Wuid: target.String()}

	if resp, err := client.IsOnWhatsApp(ctx, []string{jid.User}); err == nil {
		for _, item := range resp {
			if item.IsIn {
				info.NumberExists = true
				break
			}
		}
	}

	if client.Store != nil && client.Store.Contacts != nil {
		if contact, err := client.Store.Contacts.GetContact(ctx, target); err == nil && contact.Found {
			switch {
			case contact.FullName != "":
				info.Name = contact.FullName
			case contact.PushName != "":
				info.Name = contact.PushName
			case contact.BusinessName != "":
				info.Name = contact.BusinessName
			}
		}
	}

	if users, err := client.GetUserInfo(ctx, []types.JID{target}); err == nil {
		if u, exists := users[target]; exists {
			info.Status = u.Status
			if info.Name == "" && u.VerifiedName != nil && u.VerifiedName.Details != nil {
				info.Name = u.VerifiedName.Details.GetVerifiedName()
			}
		}
	}

	if pic, err := client.GetProfilePictureInfo(ctx, target, &whatsmeow.GetProfilePictureParams{Preview: false}); err == nil && pic != nil {
		info.Picture = pic.URL
	}

	// Número comum responde item-not-found aqui; falha de perfil comercial nunca
	// derruba o fetchProfile.
	if business, extras, err := fetchBusinessProfile(ctx, client, target); err == nil && business != nil {
		applyBusinessProfile(info, business, extras)
	}

	return info, nil
}

// ErrDeviceNotConnected sinaliza que a instância existe mas não tem sessão
// pareada — condição do chamador, não falha de servidor.
var ErrDeviceNotConnected = errors.New("device is not connected")

// FetchMessageHistory dispara um pedido de sincronização de histórico sob demanda
// ao WhatsApp. O resultado chega de forma assíncrona pelo evento HistorySync e é
// entregue ao CRM via webhook messages.set (paridade com /chat/fetchMessageHistory).
func (s *Whatsmiau) FetchMessageHistory(ctx context.Context, instanceID string, chat types.JID, count int, timestamp int64, messageID string, fromMe bool) error {
	client, ok := s.clients.Load(instanceID)
	if !ok {
		return whatsmeow.ErrClientIsNil
	}
	if client.Store == nil || client.Store.ID == nil {
		return ErrDeviceNotConnected
	}

	if count <= 0 {
		count = 50
	}

	info := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     chat,
			IsFromMe: fromMe,
		},
		ID: types.MessageID(messageID),
	}
	if timestamp > 0 {
		info.Timestamp = time.Unix(timestamp, 0)
	}

	req := client.BuildHistorySyncRequest(info, count)
	_, err := client.SendMessage(ctx, client.Store.ID.ToNonAD(), req)
	return err
}

// DownloadMediaWithPath baixa e descriptografa uma mídia a partir dos metadados
// (directPath + chaves), reconstruindo o binário sem depender do protobuf
// original. Usado pelo /chat/getBase64FromMediaMessage.
//
// O CDN do WhatsApp descarta a mídia pouco depois de todos os destinatários
// baixarem — cedo demais para um histórico importado dias depois. Quando o
// target é informado, um 410/404/403 vira um pedido de reenvio ao aparelho em
// vez de uma falha.
func (s *Whatsmiau) DownloadMediaWithPath(ctx context.Context, instanceID, directPath string, encHash, fileHash, mediaKey []byte, mediaType whatsmeow.MediaType, mmsType string, target *MediaRetryTarget) ([]byte, error) {
	client, ok := s.clients.Load(instanceID)
	if !ok {
		return nil, whatsmeow.ErrClientIsNil
	}

	return s.downloadMediaWithRetry(ctx, instanceID, client, directPath, encHash, fileHash, mediaKey, mediaType, mmsType, true, target)
}
