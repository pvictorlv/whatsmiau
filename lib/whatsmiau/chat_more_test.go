package whatsmiau

import (
	"encoding/json"
	"reflect"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func TestApplyBusinessProfileFillsEverything(t *testing.T) {
	info := &ProfileInfo{Wuid: "5511999999999@s.whatsapp.net", NumberExists: true}
	bp := &types.BusinessProfile{
		Email:   "contato@loja.com",
		Address: "Rua A, 10",
		Categories: []types.Category{
			{ID: "1", Name: "Loja de roupas"},
			{ID: "2", Name: "Moda"},
		},
		BusinessHoursTimeZone: "America/Sao_Paulo",
		BusinessHours: []types.BusinessHoursConfig{
			{DayOfWeek: "mon", Mode: "open_24h"},
			{DayOfWeek: "tue", Mode: "specific_hours", OpenTime: "540", CloseTime: "1080"},
		},
	}
	extras := businessExtras{Description: "Roupas e acessórios", Websites: []string{"https://loja.com", "https://loja.com.br"}}

	applyBusinessProfile(info, bp, extras)

	if !info.IsBusiness || info.Email != "contato@loja.com" || info.Address != "Rua A, 10" {
		t.Fatalf("basic fields wrong: %+v", info)
	}
	if info.Description != "Roupas e acessórios" {
		t.Fatalf("description = %q", info.Description)
	}
	if info.Website != "https://loja.com" || !reflect.DeepEqual(info.Websites, extras.Websites) {
		t.Fatalf("websites wrong: %q %v", info.Website, info.Websites)
	}
	if info.Category != "Loja de roupas" || !reflect.DeepEqual(info.Categories, []string{"Loja de roupas", "Moda"}) {
		t.Fatalf("categories wrong: %q %v", info.Category, info.Categories)
	}
	if info.BusinessHoursTimeZone != "America/Sao_Paulo" || len(info.BusinessHours) != 2 || info.BusinessHours[1].CloseTime != "1080" {
		t.Fatalf("hours wrong: %+v", info.BusinessHours)
	}
	if info.Wuid == "" || !info.NumberExists {
		t.Fatalf("pre-existing fields were clobbered: %+v", info)
	}
}

func TestApplyBusinessProfileSparseOmitsEmptyFields(t *testing.T) {
	info := &ProfileInfo{Wuid: "x@s.whatsapp.net"}
	applyBusinessProfile(info, &types.BusinessProfile{Email: "a@b.c"}, businessExtras{})

	raw, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"description", "website", "websites", "category", "categories", "address", "businessHours", "businessHoursTimeZone"} {
		if _, present := got[key]; present {
			t.Errorf("key %q should be omitted, got %v", key, got[key])
		}
	}
	if got["isBusiness"] != true || got["email"] != "a@b.c" {
		t.Errorf("unexpected json: %s", raw)
	}
}

func TestNonBusinessProfileJSONUnchanged(t *testing.T) {
	info := &ProfileInfo{Wuid: "x@s.whatsapp.net", NumberExists: true, Name: "Ana", Status: "oi"}
	raw, _ := json.Marshal(info)
	want := `{"wuid":"x@s.whatsapp.net","name":"Ana","numberExists":true,"status":"oi","isBusiness":false}`
	if string(raw) != want {
		t.Fatalf("got %s want %s", raw, want)
	}
}

func TestExtractBusinessExtras(t *testing.T) {
	node := &waBinary.Node{
		Tag: "business_profile",
		Content: []waBinary.Node{{
			Tag: "profile",
			Content: []waBinary.Node{
				{Tag: "description", Content: []byte("  Vendemos tudo \n")},
				{Tag: "website", Content: []byte("https://a.com")},
				{Tag: "website", Content: []byte("")},
				{Tag: "website", Content: []byte("https://b.com")},
				{Tag: "email", Content: []byte("x@y.z")},
			},
		}},
	}
	got := extractBusinessExtras(node)
	if got.Description != "Vendemos tudo" {
		t.Errorf("description = %q", got.Description)
	}
	if !reflect.DeepEqual(got.Websites, []string{"https://a.com", "https://b.com"}) {
		t.Errorf("websites = %v", got.Websites)
	}

	empty := extractBusinessExtras(&waBinary.Node{Tag: "business_profile", Content: []waBinary.Node{{Tag: "profile"}}})
	if empty.Description != "" || len(empty.Websites) != 0 {
		t.Errorf("empty profile should yield nothing: %+v", empty)
	}
	if extractBusinessExtras(nil).Description != "" {
		t.Error("nil node should yield nothing")
	}
}
