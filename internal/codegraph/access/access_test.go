package access

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newSvc(t *testing.T) (*Service, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	st, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc := NewService(st)
	if err := svc.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	return svc, path
}

func TestTenantsAndAgents_LiveWithoutARestart(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)

	if _, ok := s.Tenant(ctx, "acme"); ok {
		t.Fatal("a tenant exists before it is created")
	}
	if _, err := s.CreateTenant(ctx, "acme", "Acme", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateTenant(ctx, "acme", "", ""); err == nil {
		t.Fatal("a second create of the same key must be refused")
	}
	tok, err := s.CreateAgent(ctx, "agent-a", []string{"acme"}, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	a, ok := s.Authenticate(ctx, tok)
	if !ok || a.Name != "agent-a" || !a.Allows("acme") || a.Allows("other") {
		t.Fatalf("authenticate: %+v %v", a, ok)
	}
	if _, ok := s.Authenticate(ctx, "xat_wrong"); ok {
		t.Fatal("a wrong token was accepted")
	}
	// A tenant that does not exist cannot be granted.
	if _, err := s.CreateAgent(ctx, "agent-b", []string{"ghost"}, false, 0); err == nil {
		t.Fatal("granting a missing tenant must fail")
	}
	// Grant, then revoke, takes effect on the next call.
	_, _ = s.CreateTenant(ctx, "beta", "", "")
	if err := s.Grant(ctx, "agent-a", "beta", false); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.Authenticate(ctx, tok); !a.Allows("beta") {
		t.Fatal("grant not live")
	}
	if err := s.Grant(ctx, "agent-a", "beta", true); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.Authenticate(ctx, tok); a.Allows("beta") {
		t.Fatal("revoke not live")
	}
	// Rotating invalidates the old token.
	tok2, err := s.RotateAgent(ctx, "agent-a", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Authenticate(ctx, tok); ok {
		t.Fatal("the old token survived a rotation")
	}
	if _, ok := s.Authenticate(ctx, tok2); !ok {
		t.Fatal("the new token does not work")
	}
	// Deleting a tenant drops its grants.
	if err := s.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.Authenticate(ctx, tok2); a.Allows("acme") {
		t.Fatal("a deleted tenant is still granted")
	}
}

func TestAnotherProcessChangesAreSeenByWatchNotByRequests(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, path := newSvc(t)
	_, _ = s.CreateTenant(ctx, "acme", "", "")
	changed := make(chan struct{}, 4)
	go s.Watch(ctx, 20*time.Millisecond, func() { changed <- struct{}{} })

	other, err := OpenSQLite(path) // the admin command, a separate process
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	ocli := NewService(other)
	if err := ocli.Load(ctx); err != nil {
		t.Fatal(err)
	}
	tok, err := ocli.CreateAgent(ctx, "cli-agent", []string{"acme"}, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
	case <-time.After(2 * time.Second):
		t.Fatal("Watch did not notice the change")
	}
	if a, ok := s.Authenticate(ctx, tok); !ok || a.Name != "cli-agent" {
		t.Fatal("a token minted by another process must work once Watch has run")
	}
}

type countingStore struct {
	Store
	reads int
}

func (c *countingStore) Version(ctx context.Context) (int64, error) {
	c.reads++
	return c.Store.Version(ctx)
}
func (c *countingStore) Tenants(ctx context.Context) ([]Tenant, error) {
	c.reads++
	return c.Store.Tenants(ctx)
}
func (c *countingStore) Agents(ctx context.Context) ([]Agent, error) {
	c.reads++
	return c.Store.Agents(ctx)
}

func TestRequestsNeverTouchTheStore(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cs := &countingStore{Store: st}
	s := NewService(cs)
	if err := s.Load(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = s.CreateTenant(ctx, "acme", "", "")
	tok, _ := s.CreateAgent(ctx, "a", []string{"acme"}, false, 0)
	before := cs.reads
	for i := 0; i < 1000; i++ {
		s.Authenticate(ctx, tok)
		s.Tenant(ctx, "acme")
		s.Authenticate(ctx, "xat_wrong")
	}
	s.Tenants(ctx)
	s.Agents(ctx)
	if cs.reads != before {
		t.Fatalf("%d store reads during checks", cs.reads-before)
	}
}

func TestLastAdminCannotBeDeletedAndKeysAreChecked(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)
	if _, err := s.CreateAgent(ctx, "root", []string{"*"}, true, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteAgent(ctx, "root"); err == nil {
		t.Fatal("the last admin was deleted")
	}
	if _, err := s.CreateAgent(ctx, "root2", []string{"*"}, true, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteAgent(ctx, "root"); err != nil {
		t.Fatalf("with another admin the first may go: %v", err)
	}
	for _, bad := range []string{"", "Upper", "a/b", "../x", "-x", "a b", "x__" + string(make([]byte, 80))} {
		if _, err := s.CreateTenant(ctx, bad, "", ""); err == nil {
			t.Errorf("tenant key %q accepted", bad)
		}
	}
	if _, err := s.CreateTenant(ctx, "ok", "", "relative/dir"); err == nil {
		t.Error("a relative flush dir was accepted")
	}
}

func TestEnsureTenantAndImportAreIdempotent(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)
	for i := 0; i < 2; i++ {
		if err := s.EnsureTenant(ctx, "den", "/tmp/x"); err != nil {
			t.Fatal(err)
		}
	}
	ts, _ := s.Tenants(ctx)
	if len(ts) != 1 || ts[0].FlushDir != "/tmp/x" {
		t.Fatalf("%+v", ts)
	}
	h := HashToken("xat_old")
	if ok, err := s.ImportAgent(ctx, "old", h, []string{"den", "newer"}); err != nil || !ok {
		t.Fatalf("import: %v %v", ok, err)
	}
	if ok, _ := s.ImportAgent(ctx, "old", HashToken("xat_other"), []string{"den"}); ok {
		t.Fatal("an import replaced an existing agent")
	}
	if a, ok := s.Authenticate(ctx, "xat_old"); !ok || !a.Allows("newer") {
		t.Fatal("imported agent does not authenticate")
	}
	if _, ok := s.Tenant(ctx, "newer"); !ok {
		t.Fatal("import must create the tenants it grants")
	}
}

func TestTokenTTL_ExpiresRotatesAndExtends(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)
	clock := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return clock }
	_, _ = s.CreateTenant(ctx, "acme", "", "")

	short, err := s.CreateAgent(ctx, "short", []string{"acme"}, false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	forever, _ := s.CreateAgent(ctx, "forever", []string{"acme"}, false, 0)
	if _, ok := s.Authenticate(ctx, short); !ok {
		t.Fatal("a fresh token must work")
	}
	clock = clock.Add(59 * time.Minute)
	if _, ok := s.Authenticate(ctx, short); !ok {
		t.Fatal("expired a minute early")
	}
	clock = clock.Add(2 * time.Minute)
	if _, ok := s.Authenticate(ctx, short); ok {
		t.Fatal("a token past its ttl still works")
	}
	if _, ok := s.Authenticate(ctx, forever); !ok {
		t.Fatal("a token with no ttl expired")
	}
	as, _ := s.Agents(ctx)
	for _, a := range as {
		if a.Name == "short" && (!a.Expired(clock) || a.ExpiresAt.IsZero()) {
			t.Fatalf("agent list does not show the expiry: %+v", a)
		}
	}

	// Rotating gives a new token with a new expiry; the old stays dead.
	fresh, err := s.RotateAgent(ctx, "short", 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Authenticate(ctx, short); ok {
		t.Fatal("the old token came back")
	}
	if _, ok := s.Authenticate(ctx, fresh); !ok {
		t.Fatal("the rotated token does not work")
	}
	// SetExpiry moves it without changing the token, and can end it.
	if _, err := s.SetExpiry(ctx, "short", time.Minute); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(2 * time.Minute)
	if _, ok := s.Authenticate(ctx, fresh); ok {
		t.Fatal("a shortened expiry did not apply")
	}
	if _, err := s.SetExpiry(ctx, "short", 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Authenticate(ctx, fresh); !ok {
		t.Fatal("removing the expiry did not revive the same token")
	}
	if _, err := s.SetExpiry(ctx, "ghost", time.Hour); err == nil {
		t.Fatal("expiry on a missing agent")
	}
}

func TestParseTTL(t *testing.T) {
	for in, want := range map[string]time.Duration{"never": 0, "0": 0, "30d": 30 * 24 * time.Hour, "24h": 24 * time.Hour, "90m": 90 * time.Minute, "1d": 24 * time.Hour} {
		if got, err := ParseTTL(in); err != nil || got != want {
			t.Errorf("%q: %v %v", in, got, err)
		}
	}
	for _, bad := range []string{"", "soon", "-5d", "0d", "5x", "10s", "1.5d", "d"} {
		if _, err := ParseTTL(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestExpiryIsKeptByTheStoreAndAnOldFileGainsTheColumn(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.db")
	// A file made before tokens could expire: the table has no expires_at.
	raw, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.db.Exec(`DROP TABLE access_agents; CREATE TABLE access_agents (name TEXT PRIMARY KEY, hash TEXT NOT NULL UNIQUE, admin INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL);`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	st, err := OpenSQLite(path) // must add the column, not fail
	if err != nil {
		t.Fatalf("reopen an old file: %v", err)
	}
	defer st.Close()
	s := NewService(st)
	if err := s.Load(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = s.CreateTenant(ctx, "acme", "", "")
	if _, err := s.CreateAgent(ctx, "a", []string{"acme"}, false, 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	s2 := NewService(st)
	_ = s2.Load(ctx)
	as, _ := s2.Agents(ctx)
	if len(as) != 1 || as[0].ExpiresAt.IsZero() {
		t.Fatalf("expiry not stored: %+v", as)
	}
}

func TestFirstAdmin_GeneratedOnceAndHeldAsAHash(t *testing.T) {
	ctx := context.Background()
	s, path := newSvc(t)
	tok, err := s.EnsureAdmin(ctx, 90*24*time.Hour)
	if err != nil || tok == "" {
		t.Fatalf("a fresh store must get an admin: %q %v", tok, err)
	}
	a, ok := s.Authenticate(ctx, tok)
	if !ok || !a.Admin || !a.Allows("anything") || a.Name != FirstAdminName || a.ExpiresAt.IsZero() {
		t.Fatalf("first admin: %+v %v", a, ok)
	}
	// Every later start changes nothing while an admin works, even after the
	// admin rotated its token through the tools.
	tok2, err := s.RotateAgent(ctx, FirstAdminName, 0)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := s.EnsureAdmin(ctx, time.Hour); err != nil || again != "" {
		t.Fatalf("a start with a working admin issued a token: %q %v", again, err)
	}
	if _, ok := s.Authenticate(ctx, tok2); !ok {
		t.Fatal("the rotated token stopped working after a start")
	}
	if _, ok := s.Authenticate(ctx, tok); ok {
		t.Fatal("the token rotated away came back")
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), tok) || strings.Contains(string(raw), tok2) {
		t.Fatal("a token is stored in the file")
	}
	// Any working admin counts, whatever its name.
	s2, _ := newSvc(t)
	if _, err := s2.CreateAgent(ctx, "ops", []string{"*"}, true, 0); err != nil {
		t.Fatal(err)
	}
	if again, _ := s2.EnsureAdmin(ctx, 0); again != "" {
		t.Fatal("a store with an admin got another")
	}
}

func TestFirstAdmin_ExpiredAdminIsReissued(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	old, _ := s.EnsureAdmin(ctx, time.Hour)
	now = now.Add(2 * time.Hour)
	tok, err := s.EnsureAdmin(ctx, time.Hour)
	if err != nil || tok == "" || tok == old {
		t.Fatalf("an expired admin must be reissued at start: %q %v", tok, err)
	}
	if _, ok := s.Authenticate(ctx, tok); !ok {
		t.Fatal("reissued token does not work")
	}
}

const suppliedToken = "xat_supplied-by-a-mounted-secret-0123456789"

func TestFirstAdmin_SuppliedTokenOnAFreshStore(t *testing.T) {
	ctx := context.Background()
	s, path := newSvc(t)
	tok, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken)
	if err != nil || tok != suppliedToken {
		t.Fatalf("a fresh store must take the supplied token: %q %v", tok, err)
	}
	a, ok := s.Authenticate(ctx, suppliedToken)
	if !ok || !a.Admin || !a.Allows("anything") || a.Name != FirstAdminName || a.Hash != HashToken(suppliedToken) {
		t.Fatalf("first admin: %+v %v", a, ok)
	}
	if raw, _ := os.ReadFile(path); strings.Contains(string(raw), suppliedToken) {
		t.Fatal("the token is stored in the file")
	}
}

func TestFirstAdmin_WorkingAdminIgnoresTheSuppliedToken(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)
	if _, err := s.EnsureAdminWithToken(ctx, 0, suppliedToken); err != nil {
		t.Fatal(err)
	}
	rotated, err := s.RotateAgent(ctx, FirstAdminName, 0)
	if err != nil {
		t.Fatal(err)
	}
	// A restart with the same file while the admin works.
	if again, err := s.EnsureAdminWithToken(ctx, 0, suppliedToken); err != nil || again != "" {
		t.Fatalf("a start with a working admin used the file: %q %v", again, err)
	}
	if _, ok := s.Authenticate(ctx, rotated); !ok {
		t.Fatal("the rotated token stopped working after a start")
	}
	if _, ok := s.Authenticate(ctx, suppliedToken); ok {
		t.Fatal("the file's token came back after a rotation")
	}
}

func TestFirstAdmin_NeverRotatedAdminIsRenewedAfterExpiry(t *testing.T) {
	ctx := context.Background()
	s, _ := newSvc(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	if _, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	tok, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken)
	if err != nil || tok != suppliedToken {
		t.Fatalf("the same unrevoked token must be renewed: %q %v", tok, err)
	}
	if _, ok := s.Authenticate(ctx, suppliedToken); !ok {
		t.Fatal("the renewed token does not work")
	}
}

// rotatedAwayAndExpired leaves the store as a restart finds it after an operator
// rotated agent admin away from the supplied token and every admin expired.
func rotatedAwayAndExpired(t *testing.T) (*Service, string, func()) {
	t.Helper()
	ctx := context.Background()
	s, path := newSvc(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	if _, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RotateAgent(ctx, FirstAdminName, time.Hour); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	return s, path, func() { now = now.Add(time.Minute) }
}

func TestFirstAdmin_RotatedAwayAndExpiredFailsClosed(t *testing.T) {
	ctx := context.Background()
	s, _, _ := rotatedAwayAndExpired(t)
	tok, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken)
	if err == nil || tok != "" || !strings.Contains(err.Error(), "delete the agent") {
		t.Fatalf("a rotated-away admin must refuse the start with the break-glass path: %q %v", tok, err)
	}
	if _, ok := s.Authenticate(ctx, suppliedToken); ok {
		t.Fatal("the rotated-away token works again")
	}
}

func TestFirstAdmin_DeletedAdminTakesANewSuppliedToken(t *testing.T) {
	ctx := context.Background()
	s, path, _ := rotatedAwayAndExpired(t)
	// Break-glass: the cluster admin deletes the agent record (the last-admin
	// guard is for the tools) and replaces the Secret; the pod restarts.
	st := mustOpen(t, path)
	if err := st.DeleteAgent(ctx, FirstAdminName); err != nil {
		t.Fatal(err)
	}
	s2 := NewService(st)
	s2.now = s.now
	if err := s2.Load(ctx); err != nil {
		t.Fatal(err)
	}
	const fresh = "xat_a-new-secret-after-the-break-glass-0123456789"
	tok, err := s2.EnsureAdminWithToken(ctx, time.Hour, fresh)
	if err != nil || tok != fresh {
		t.Fatalf("a new token must be accepted once the admin record is gone: %q %v", tok, err)
	}
	if a, ok := s2.Authenticate(ctx, fresh); !ok || !a.Admin {
		t.Fatal("the new token does not work")
	}
	if _, ok := s2.Authenticate(ctx, suppliedToken); ok {
		t.Fatal("the old token works")
	}
}

func mustOpen(t *testing.T, path string) *SQLite {
	t.Helper()
	st, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// A rotated-away admin, a second admin and then the deletion of agent admin
// leave admin records that are all expired and none named admin: a restart must
// not hand the file's token an all-tenant admin again.
func TestFirstAdmin_DeletedAdminDoesNotReviveTheFileToken(t *testing.T) {
	for _, rotate := range []bool{true, false} {
		ctx := context.Background()
		s, _ := newSvc(t)
		now := time.Now()
		s.now = func() time.Time { return now }
		if _, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken); err != nil {
			t.Fatal(err)
		}
		if rotate {
			if _, err := s.RotateAgent(ctx, FirstAdminName, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.CreateAgent(ctx, "ops", []string{"*"}, true, time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteAgent(ctx, FirstAdminName); err != nil {
			t.Fatalf("a second admin exists, so the guard lets admin go: %v", err)
		}
		if err := s.DeleteAgent(ctx, "ops"); err == nil {
			t.Fatal("the last admin record must stay, whatever its expiry: zero admin records is break-glass only")
		}
		now = now.Add(2 * time.Hour) // every admin has expired
		tok, err := s.EnsureAdminWithToken(ctx, time.Hour, suppliedToken)
		if err == nil || tok != "" || !strings.Contains(err.Error(), "delete the agent") {
			t.Fatalf("rotate=%v: a deleted admin must refuse the start: %q %v", rotate, tok, err)
		}
		if _, ok := s.Authenticate(ctx, suppliedToken); ok {
			t.Fatalf("rotate=%v: the file token is an admin again", rotate)
		}
	}
}

// Two replicas share one store and each keeps its own copy of the agents. A
// change made on one must not be undone by a change made on the other before
// its copy catches up (a lost update): the rotated-away token must stay dead.
func TestStaleReplica_ChangesDoNotUndoEachOther(t *testing.T) {
	ctx := context.Background()
	steps := map[string]func(a, b *Service, old string) (string, error){
		"rotate then grant": func(a, b *Service, old string) (string, error) {
			tok, err := a.RotateAgent(ctx, "bot", 0)
			if err != nil {
				return "", err
			}
			return tok, b.Grant(ctx, "bot", "beta", false)
		},
		"rotate then set expiry": func(a, b *Service, old string) (string, error) {
			tok, err := a.RotateAgent(ctx, "bot", 0)
			if err != nil {
				return "", err
			}
			_, err = b.SetExpiry(ctx, "bot", time.Hour)
			return tok, err
		},
		"revoke then rotate": func(a, b *Service, old string) (string, error) {
			if err := a.Grant(ctx, "bot", "acme", true); err != nil {
				return "", err
			}
			tok, err := b.RotateAgent(ctx, "bot", 0)
			return tok, err
		},
	}
	for name, step := range steps {
		t.Run(name, func(t *testing.T) {
			a, path := newSvc(t)
			st, err := OpenSQLite(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Close() })
			b := NewService(st)
			for _, k := range []string{"acme", "beta"} {
				if _, err := a.CreateTenant(ctx, k, "", ""); err != nil {
					t.Fatal(err)
				}
			}
			old, err := a.CreateAgent(ctx, "bot", []string{"acme"}, false, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Load(ctx); err != nil { // b now holds the agent, as after a poll
				t.Fatal(err)
			}
			cur, err := step(a, b, old)
			if err != nil {
				t.Fatal(err)
			}
			// Whatever the order, once both have caught up the old token is dead.
			for _, s := range []*Service{a, b} {
				if err := s.Load(ctx); err != nil {
					t.Fatal(err)
				}
				if _, ok := s.Authenticate(ctx, old); ok {
					t.Fatal("the token that was rotated away works again")
				}
				ag, ok := s.Authenticate(ctx, cur)
				if !ok {
					t.Fatal("the current token stopped working")
				}
				if name == "revoke then rotate" && ag.Allows("acme") {
					t.Fatal("a revoked tenant came back")
				}
				if name == "rotate then grant" && !ag.Allows("beta") {
					t.Fatal("the grant was lost")
				}
				if name == "rotate then set expiry" && ag.ExpiresAt.IsZero() {
					t.Fatal("the expiry was lost")
				}
			}
		})
	}
}

func TestUpdateAgent_MissingAgentIsAnError(t *testing.T) {
	s, _ := newSvc(t)
	if err := s.Grant(context.Background(), "ghost", "acme", true); err == nil {
		t.Fatal("changing an agent that does not exist must fail, not create it")
	}
}
