package httpguard

// Browser sign-in for a token-protected server. A browser cannot attach a
// header to a page load or a WebSocket, so it signs in once:
//
//   - GET /login serves a form with one password field.
//   - POST /login sends the token in the request body (never the URL, so it is
//     not kept in history, a proxy log or a Referer), and on success the server
//     sets a cookie holding a random session id, not the token.
//   - The session lives in process memory only and ends at its expiry, at
//     POST /logout, or when the server restarts (with several replicas, when the
//     last one that knows it does: see Share). The token is checked again
//     for every request through the session's subject (see Sessions.Get), so
//     a revoked or rotated token ends its sessions at once.

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"html/template"
	"net/http"
	"strings"
	"sync"
	"time"
)

// SessionCookie names the browser session cookie.
const SessionCookie = "xray_session"

// SessionTTL is how long a browser session lasts.
const SessionTTL = 12 * time.Hour

// Session is what the server keeps for one signed-in browser.
type Session struct {
	Subject string // what the token resolved to (an agent's token hash, or "token")
	Expires time.Time
}

// Record is a session as replicas tell each other of it. It does not hold the id a
// browser shows, only its hash.
type Record struct {
	Key     string    `json:"key"`
	Subject string    `json:"subject,omitempty"`
	Expires time.Time `json:"expires"`
	Ended   bool      `json:"ended,omitempty"` // signed out; kept until Expires, so that nobody brings it back
}

// Sessions keeps browser sessions in memory, keyed by the hash of a random id.
type Sessions struct {
	mu    sync.Mutex
	m     map[string]Record
	share func(Record)
	ttl   time.Duration
	now   func() time.Time
}

// NewSessions returns an empty store whose sessions last ttl.
func NewSessions(ttl time.Duration) *Sessions {
	return &Sessions{m: map[string]Record{}, ttl: ttl, now: time.Now}
}

func sessionKey(id string) string {
	h := sha256.Sum256([]byte(id))
	return hex.EncodeToString(h[:])
}

// Share has tell called with every session that begins or ends here, before the
// browser gets its answer. Call it before the first request.
func (s *Sessions) Share(tell func(Record)) { s.share = tell }

// Merge takes in what another replica tells. A session that has ended stays ended.
func (s *Sessions) Merge(r Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(r.Key) != 64 || !s.now().Before(r.Expires) || r.Expires.After(s.now().Add(s.ttl+time.Minute)) {
		return
	}
	if cur, ok := s.m[r.Key]; ok && cur.Ended {
		return
	}
	if r.Ended {
		r.Subject = ""
	}
	s.m[r.Key] = r
}

// Records returns every session known here, for a replica that has just connected.
func (s *Sessions) Records() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Record, 0, len(s.m))
	for _, r := range s.m {
		if s.now().Before(r.Expires) {
			out = append(out, r)
		}
	}
	return out
}

func (s *Sessions) tell(r Record) {
	if s.share != nil {
		s.share(r)
	}
}

// New starts a session for subject, ending no later than notAfter when that is
// set (a token that expires sooner than the session).
func (s *Sessions) New(subject string, notAfter time.Time) (string, Session, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", Session{}, err
	}
	id := hex.EncodeToString(b)
	exp := s.now().Add(s.ttl)
	if !notAfter.IsZero() && notAfter.Before(exp) {
		exp = notAfter
	}
	ses, rec := Session{Subject: subject, Expires: exp}, Record{Key: sessionKey(id), Subject: subject, Expires: exp}
	defer s.tell(rec) // after the lock is free
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for k, v := range s.m { // drop expired sessions as new ones start
		if !now.Before(v.Expires) {
			delete(s.m, k)
		}
	}
	s.m[rec.Key] = rec
	return id, ses, nil
}

// Get returns the live session for the request's cookie.
func (s *Sessions) Get(r *http.Request) (Session, bool) {
	c, err := r.Cookie(SessionCookie)
	if err != nil || c.Value == "" {
		return Session{}, false
	}
	return s.Find(c.Value)
}

// Find returns the live session of an id.
func (s *Sessions) Find(id string) (Session, bool) {
	key := sessionKey(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.m[key]
	if !ok || r.Ended {
		return Session{}, false
	}
	if !s.now().Before(r.Expires) {
		delete(s.m, key)
		return Session{}, false
	}
	return Session{Subject: r.Subject, Expires: r.Expires}, true
}

// End removes the request's session, if any.
func (s *Sessions) End(r *http.Request) {
	c, err := r.Cookie(SessionCookie)
	if err != nil {
		return
	}
	key := sessionKey(c.Value)
	s.mu.Lock()
	rec, ok := s.m[key]
	if ok {
		rec = Record{Key: key, Expires: rec.Expires, Ended: true}
		s.m[key] = rec
	}
	s.mu.Unlock()
	if ok {
		s.tell(rec)
	}
}

// LoginCheck resolves a submitted token to a session subject and the time the
// token itself stops working (zero for never). ok=false refuses the sign-in.
type LoginCheck func(r *http.Request, token string) (subject string, notAfter time.Time, ok bool)

// Login serves /login and /logout. It reports whether it handled the request.
func Login(w http.ResponseWriter, r *http.Request, s *Sessions, check LoginCheck) bool {
	switch r.URL.Path {
	case "/login":
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			loginPage(w, http.StatusOK, false)
		case http.MethodPost:
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			if err := r.ParseForm(); err != nil {
				loginPage(w, http.StatusBadRequest, true)
				return true
			}
			subject, notAfter, ok := check(r, strings.TrimSpace(r.PostForm.Get("token")))
			if !ok {
				loginPage(w, http.StatusUnauthorized, true)
				return true
			}
			id, ses, err := s.New(subject, notAfter)
			if err != nil {
				http.Error(w, "could not start a session", http.StatusInternalServerError)
				return true
			}
			http.SetCookie(w, &http.Cookie{Name: SessionCookie, Value: id, Path: "/", Expires: ses.Expires,
				HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: secure(r)})
			http.Redirect(w, r, "/ui", http.StatusSeeOther)
		default:
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return true
	case "/logout":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return true
		}
		s.End(r)
		http.SetCookie(w, &http.Cookie{Name: SessionCookie, Value: "", Path: "/", MaxAge: -1,
			HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: secure(r)})
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return true
	}
	return false
}

// WantsPage reports whether an unauthenticated request is a browser opening a
// page, which is sent to /login rather than given a bare 401.
func WantsPage(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	p := r.URL.Path
	if p != "/" && p != "/ui" && !strings.HasPrefix(p, "/ui/") {
		return false
	}
	return strings.Contains(r.Header.Get("Accept"), "text/html")
}

func secure(r *http.Request) bool {
	return r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

var loginTmpl = template.Must(template.New("login").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>X-Ray sign in</title>
<style>
body{font:15px/1.4 system-ui,sans-serif;background:#f5f4ef;color:#222;display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0}
form{background:#fff;border:1px solid #ddd;border-radius:8px;padding:24px;width:min(360px,90vw)}
h1{font-size:18px;margin:0 0 16px}label{display:block;margin-bottom:6px}
input{width:100%;box-sizing:border-box;padding:8px;font:inherit;border:1px solid #bbb;border-radius:4px}
button{margin-top:12px;padding:8px 16px;font:inherit;border:0;border-radius:4px;background:#222;color:#fff;cursor:pointer}
p.err{color:#a00;margin:0 0 12px}
</style></head><body>
<form method="post" action="/login" autocomplete="off">
<h1>X-Ray</h1>
{{if .}}<p class="err">That token was not accepted.</p>{{end}}
<label for="token">Agent token</label>
<input id="token" name="token" type="password" autofocus required autocomplete="off" spellcheck="false">
<button type="submit">Sign in</button>
</form></body></html>`))

func loginPage(w http.ResponseWriter, code int, failed bool) {
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	// same-origin, not no-referrer: under no-referrer a browser posts the form
	// with "Origin: null", which the origin check refuses.
	h.Set("Referrer-Policy", "same-origin")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
	w.WriteHeader(code)
	_ = loginTmpl.Execute(w, failed)
}
