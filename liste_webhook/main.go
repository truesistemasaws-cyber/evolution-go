package main

import (
	"bufio"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Event struct {
	ID         string          `json:"id"`
	ReceivedAt time.Time       `json:"receivedAt"`
	Instance   string          `json:"instance"`
	Type       string          `json:"event"`
	Data       json.RawMessage `json:"data,omitempty"`
	Payload    json.RawMessage `json:"payload"`
}

type Hub struct {
	mu      sync.RWMutex
	recent  []Event
	limit   int
	clients map[chan Event]struct{}
	file    *os.File
}

func NewHub(limit int, dataFile string) (*Hub, error) {
	h := &Hub{limit: limit, clients: make(map[chan Event]struct{})}
	if dataFile == "" {
		return h, nil
	}
	if err := os.MkdirAll(filepath.Dir(dataFile), 0o755); err != nil {
		return nil, err
	}
	if err := h.load(dataFile); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(dataFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	h.file = f
	return h, nil
}

func (h *Hub) load(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	buf := make([]byte, 64*1024)
	s.Buffer(buf, 5*1024*1024)
	for s.Scan() {
		var e Event
		if json.Unmarshal(s.Bytes(), &e) == nil {
			h.recent = append(h.recent, e)
			if len(h.recent) > h.limit {
				h.recent = h.recent[len(h.recent)-h.limit:]
			}
		}
	}
	return s.Err()
}

func (h *Hub) Publish(e Event) error {
	h.mu.Lock()
	h.recent = append(h.recent, e)
	if len(h.recent) > h.limit {
		h.recent = h.recent[len(h.recent)-h.limit:]
	}
	if h.file != nil {
		line, err := json.Marshal(e)
		if err != nil {
			h.mu.Unlock()
			return err
		}
		if _, err := h.file.Write(append(line, '\n')); err != nil {
			h.mu.Unlock()
			return err
		}
	}
	clients := make([]chan Event, 0, len(h.clients))
	for ch := range h.clients {
		clients = append(clients, ch)
	}
	h.mu.Unlock()
	for _, ch := range clients {
		select {
		case ch <- e:
		default:
		}
	}
	return nil
}

func (h *Hub) Recent(instance, eventType string, limit int) []Event {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]Event, 0, limit)
	for i := len(h.recent) - 1; i >= 0 && len(out) < limit; i-- {
		e := h.recent[i]
		if instance != "" && !strings.EqualFold(e.Instance, instance) {
			continue
		}
		if eventType != "" && !strings.EqualFold(e.Type, eventType) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func (h *Hub) Subscribe() (chan Event, func()) {
	ch := make(chan Event, 64)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.clients, ch)
		close(ch)
		h.mu.Unlock()
	}
}

type Server struct {
	hub          *Hub
	webhookToken string
	consumerKey  string
	maxBody      int64
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.dashboard)
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("POST /webhook", s.receive)
	mux.HandleFunc("POST /webhook/{instance}", s.receive)
	mux.HandleFunc("GET /events", s.authorizeConsumer(s.events))
	mux.HandleFunc("GET /stream", s.authorizeConsumer(s.stream))
	return logging(mux)
}

func (s *Server) dashboard(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = io.WriteString(w, dashboardHTML)
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) receive(w http.ResponseWriter, r *http.Request) {
	if s.webhookToken != "" && !secureEqual(token(r), s.webhookToken) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid webhook token"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBody)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
		return
	}
	if !json.Valid(body) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	var envelope struct {
		Event        string          `json:"event"`
		Instance     string          `json:"instance"`
		InstanceID   string          `json:"instanceId"`
		InstanceName string          `json:"instanceName"`
		Data         json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid payload"})
		return
	}
	instance := strings.TrimSpace(r.PathValue("instance"))
	if instance == "" {
		instance = strings.TrimSpace(envelope.Instance)
	}
	if instance == "" {
		instance = strings.TrimSpace(envelope.InstanceName)
	}
	if instance == "" {
		instance = strings.TrimSpace(envelope.InstanceID)
	}
	if instance == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "instance is required in URL or payload"})
		return
	}
	e := Event{
		ID: fmt.Sprintf("%d", time.Now().UnixNano()), ReceivedAt: time.Now().UTC(),
		Instance: instance, Type: envelope.Event, Data: envelope.Data, Payload: append(json.RawMessage(nil), body...),
	}
	if e.Type == "" {
		e.Type = "unknown"
	}
	if err := s.hub.Publish(e); err != nil {
		log.Printf("persist event: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not persist event"})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": true, "id": e.ID, "instance": e.Instance, "event": e.Type})
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	limit := intQuery(r, "limit", 100, 1, 1000)
	items := s.hub.Recent(r.URL.Query().Get("instance"), r.URL.Query().Get("event"), limit)
	writeJSON(w, http.StatusOK, map[string]any{"events": items, "count": len(items)})
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch, unsubscribe := s.hub.Subscribe()
	defer unsubscribe()
	instance, eventType := r.URL.Query().Get("instance"), r.URL.Query().Get("event")
	keepAlive := time.NewTicker(20 * time.Second)
	defer keepAlive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepAlive.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case e := <-ch:
			if instance != "" && !strings.EqualFold(e.Instance, instance) {
				continue
			}
			if eventType != "" && !strings.EqualFold(e.Type, eventType) {
				continue
			}
			data, _ := json.Marshal(e)
			fmt.Fprintf(w, "id: %s\nevent: webhook\ndata: %s\n\n", e.ID, data)
			flusher.Flush()
		}
	}
}

func (s *Server) authorizeConsumer(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.consumerKey != "" && !secureEqual(token(r), s.consumerKey) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid consumer key"})
			return
		}
		next(w, r)
	}
}

func token(r *http.Request) string {
	if v := strings.TrimSpace(r.URL.Query().Get("token")); v != "" {
		return v
	}
	if v := strings.TrimSpace(r.Header.Get("X-Webhook-Token")); v != "" {
		return v
	}
	if v := strings.TrimSpace(r.Header.Get("X-API-Key")); v != "" {
		return v
	}
	v := strings.TrimSpace(r.Header.Get("Authorization"))
	return strings.TrimSpace(strings.TrimPrefix(v, "Bearer "))
}

func secureEqual(a, b string) bool {
	return len(a) == len(b) && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func intQuery(r *http.Request, name string, fallback, min, max int) int {
	v, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil || v < min {
		return fallback
	}
	if v > max {
		return max
	}
	return v
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(start).Round(time.Millisecond))
	})
}

func envInt64(name string, fallback int64) int64 {
	v, err := strconv.ParseInt(os.Getenv(name), 10, 64)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	hub, err := NewHub(int(envInt64("RECENT_EVENTS_LIMIT", 1000)), os.Getenv("EVENTS_FILE"))
	if err != nil {
		log.Fatal(err)
	}
	s := &Server{
		hub: hub, webhookToken: os.Getenv("WEBHOOK_TOKEN"), consumerKey: os.Getenv("CONSUMER_API_KEY"),
		maxBody: envInt64("MAX_BODY_BYTES", 10*1024*1024),
	}
	server := &http.Server{Addr: ":" + port, Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	log.Printf("liste_webhook listening on :%s", port)
	log.Fatal(server.ListenAndServe())
}

const dashboardHTML = `<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>EvolutionGo · Webhook ao vivo</title>
<style>
:root{color-scheme:dark;--bg:#07111f;--panel:#0d1b2d;--line:#20334a;--text:#e7eef7;--muted:#91a4ba;--green:#36d399;--blue:#5aa9ff;--red:#fb7185}*{box-sizing:border-box}body{margin:0;background:linear-gradient(145deg,#07111f,#0c1728);color:var(--text);font:14px system-ui,sans-serif}main{max-width:1200px;margin:auto;padding:24px}.top{display:flex;justify-content:space-between;gap:16px;align-items:center;margin-bottom:20px}h1{margin:0;font-size:25px}.sub{color:var(--muted);margin-top:5px}.status{display:flex;align-items:center;gap:8px;background:var(--panel);border:1px solid var(--line);padding:9px 13px;border-radius:99px}.dot{width:9px;height:9px;border-radius:50%;background:var(--red)}.online .dot{background:var(--green);box-shadow:0 0 12px var(--green)}.controls{display:grid;grid-template-columns:2fr 1fr 1fr auto auto;gap:10px;background:var(--panel);border:1px solid var(--line);padding:14px;border-radius:14px;margin-bottom:16px}input,button{border:1px solid var(--line);border-radius:9px;background:#081423;color:var(--text);padding:11px 12px}button{cursor:pointer;background:#123152}button.primary{background:#1768ac}.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:16px}.stat{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:14px}.stat strong{display:block;font-size:21px}.stat span{color:var(--muted)}#events{display:flex;flex-direction:column;gap:10px}.event{background:var(--panel);border:1px solid var(--line);border-left:3px solid var(--blue);border-radius:10px;padding:13px}.meta{display:flex;gap:9px;flex-wrap:wrap;align-items:center}.tag{background:#102d48;color:#a9d5ff;padding:3px 8px;border-radius:99px}.time{color:var(--muted);margin-left:auto}.message{font-size:16px;margin:10px 0 5px;white-space:pre-wrap}.small{color:var(--muted)}details{margin-top:8px}pre{overflow:auto;background:#06101c;padding:10px;border-radius:8px;color:#b9caDC}.empty{text-align:center;color:var(--muted);padding:60px 20px}@media(max-width:800px){.controls{grid-template-columns:1fr}.stats{grid-template-columns:1fr}.top{align-items:flex-start;flex-direction:column}.time{margin-left:0}}
</style></head>
<body><main>
<div class="top"><div><h1>Webhook EvolutionGo</h1><div class="sub">Conversas e eventos de todas as instâncias em tempo real</div></div><div id="status" class="status"><i class="dot"></i><span>Desconectado</span></div></div>
<div class="controls"><input id="key" type="password" placeholder="CONSUMER_API_KEY"><input id="instance" placeholder="Filtrar instância"><input id="type" placeholder="Evento (ex: Message)"><button class="primary" id="connect">Conectar</button><button id="clear">Limpar tela</button></div>
<div class="stats"><div class="stat"><strong id="total">0</strong><span>eventos exibidos</span></div><div class="stat"><strong id="messages">0</strong><span>mensagens</span></div><div class="stat"><strong id="instances">0</strong><span>instâncias ativas</span></div></div>
<section id="events"><div class="empty">Informe a chave de consumo e clique em Conectar.</div></section>
</main><script>
const $=id=>document.getElementById(id), box=$('events'), seen=new Set();let source,total=0,messages=0;
$('key').value=localStorage.getItem('lw_consumer_key')||'';
function query(){const q=new URLSearchParams({token:$('key').value});if($('instance').value)q.set('instance',$('instance').value);if($('type').value)q.set('event',$('type').value);return q}
function textOf(e){const d=e.data||{},m=d.message||d.Message||{};return m.conversation||m.extendedTextMessage?.text||m.imageMessage?.caption||m.videoMessage?.caption||d.text||''}
function render(e,prepend=true){if(seen.has(e.id))return;seen.add(e.id);if(box.querySelector('.empty'))box.innerHTML='';const el=document.createElement('article');el.className='event';const txt=textOf(e);el.innerHTML='<div class="meta"><b>'+esc(e.instance)+'</b><span class="tag">'+esc(e.event)+'</span><span class="time">'+new Date(e.receivedAt).toLocaleString('pt-BR')+'</span></div>'+(txt?'<div class="message">'+esc(txt)+'</div>':'')+'<div class="small">ID '+esc(e.id)+'</div><details><summary>Ver payload</summary><pre>'+esc(JSON.stringify(e.payload,null,2))+'</pre></details>';prepend?box.prepend(el):box.append(el);total++;if(/message/i.test(e.event))messages++;$('total').textContent=total;$('messages').textContent=messages;const set=new Set([...box.querySelectorAll('.meta b')].map(x=>x.textContent));$('instances').textContent=set.size}
function esc(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function connect(){if(!$('key').value)return alert('Informe a CONSUMER_API_KEY');localStorage.setItem('lw_consumer_key',$('key').value);if(source)source.close();seen.clear();total=messages=0;box.innerHTML='';try{const r=await fetch('/events?'+query());if(!r.ok)throw Error('Chave inválida');const data=await r.json();[...data.events].reverse().forEach(e=>render(e,false));}catch(e){box.innerHTML='<div class="empty">'+esc(e.message)+'</div>';return}source=new EventSource('/stream?'+query());source.onopen=()=>{$('status').classList.add('online');$('status').querySelector('span').textContent='Ao vivo'};source.addEventListener('webhook',x=>render(JSON.parse(x.data)));source.onerror=()=>{$('status').classList.remove('online');$('status').querySelector('span').textContent='Reconectando…'}}
$('connect').onclick=connect;$('clear').onclick=()=>{box.innerHTML='<div class="empty">Tela limpa. Novos eventos aparecerão aqui.</div>';seen.clear();total=messages=0;$('total').textContent=$('messages').textContent=$('instances').textContent='0'};
</script></body></html>`
