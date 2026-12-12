package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDashboard(t *testing.T) {
	h, _ := NewHub(10, "")
	s := &Server{hub: h, maxBody: 1024}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	body, _ := io.ReadAll(w.Result().Body)
	if w.Code != http.StatusOK || !strings.Contains(string(body), "Webhook EvolutionGo") {
		t.Fatalf("dashboard unavailable: status=%d", w.Code)
	}
}

func TestReceiveAndList(t *testing.T) {
	h, err := NewHub(10, "")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{hub: h, webhookToken: "hook", consumerKey: "agent", maxBody: 1024}
	ts := httptest.NewServer(s.routes())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/webhook/vendas", strings.NewReader(`{"event":"Message","data":{"message":{"conversation":"oi"}}}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Token", "hook")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", res.StatusCode)
	}
	res.Body.Close()

	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/events?instance=vendas", nil)
	req.Header.Set("X-API-Key", "agent")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	if got := len(h.Recent("vendas", "Message", 10)); got != 1 {
		t.Fatalf("events = %d", got)
	}
}

func TestRejectsInvalidToken(t *testing.T) {
	h, _ := NewHub(10, "")
	s := &Server{hub: h, webhookToken: "secret", maxBody: 1024}
	r := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(`{"instance":"x"}`))
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", w.Code)
	}
}

func TestAcceptsTokenInQueryString(t *testing.T) {
	h, _ := NewHub(10, "")
	s := &Server{hub: h, webhookToken: "secret", maxBody: 1024}
	r := httptest.NewRequest(http.MethodPost, "/webhook?token=secret", strings.NewReader(`{"instance":"x","event":"Message"}`))
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d", w.Code)
	}
}

func TestAcceptsEvolutionGoInstanceFields(t *testing.T) {
	h, _ := NewHub(10, "")
	s := &Server{hub: h, webhookToken: "secret", maxBody: 2048}
	r := httptest.NewRequest(http.MethodPost, "/webhook?token=secret", strings.NewReader(`{"event":"Message","instanceId":"uuid-1","instanceName":"87_sdr_muse","data":{"Message":{"conversation":"mensagem real"}}}`))
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s", w.Code, w.Body.String())
	}
	events := h.Recent("87_sdr_muse", "Message", 10)
	if len(events) != 1 {
		t.Fatalf("events = %d", len(events))
	}
}
