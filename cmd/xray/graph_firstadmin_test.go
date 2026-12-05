package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	tenantacc "github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
)

func firstAdminSvc(t *testing.T) *tenantacc.Service {
	t.Helper()
	st, err := tenantacc.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc := tenantacc.NewService(st)
	if err := svc.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	return svc
}

func tokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestEnsureFirstAdmin_TokenFilePrintsNothing(t *testing.T) {
	ctx := context.Background()
	svc := firstAdminSvc(t)
	const tok = "file-token-0123456789abcdef"
	var out, logs bytes.Buffer
	if err := ensureFirstAdmin(ctx, svc, 0, tokenFile(t, tok+"\n"), &out, zerolog.New(&logs)); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 || strings.Contains(logs.String(), tok) {
		t.Fatalf("the token reached the output or the log: %q %q", out.String(), logs.String())
	}
	if a, ok := svc.Authenticate(ctx, tok); !ok || !a.Admin || a.Name != tenantacc.FirstAdminName {
		t.Fatalf("the file's token does not sign in as admin: %+v %v", a, ok)
	}
}

func TestEnsureFirstAdmin_BadTokenFileRefusesTheStart(t *testing.T) {
	ctx := context.Background()
	for name, path := range map[string]string{
		"missing":   filepath.Join(t.TempDir(), "nope"),
		"too short": tokenFile(t, "short"),
		"empty":     tokenFile(t, ""),
		"blank":     tokenFile(t, " \n\t\n"),
	} {
		svc := firstAdminSvc(t)
		err := ensureFirstAdmin(ctx, svc, 0, path, &bytes.Buffer{}, zerolog.Nop())
		if err == nil || !strings.Contains(err.Error(), "-first-admin-token-file") {
			t.Fatalf("%s: want a start refusal naming the flag, got %v", name, err)
		}
		if as, _ := svc.Agents(ctx); len(as) != 0 {
			t.Fatalf("%s: an admin was created: %+v", name, as)
		}
	}
}

func TestEnsureFirstAdmin_NoFlagPrintsARandomTokenOnce(t *testing.T) {
	svc := firstAdminSvc(t)
	var out bytes.Buffer
	if err := ensureFirstAdmin(context.Background(), svc, 0, "", &out, zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "xat_") || !strings.Contains(out.String(), "no working admin") {
		t.Fatalf("today's printed token is gone: %q", out.String())
	}
}

func TestEnsureFirstAdmin_RotatedAwayAndExpiredRefusesTheStartAndPrintsNothing(t *testing.T) {
	ctx := context.Background()
	svc := firstAdminSvc(t)
	file := tokenFile(t, "file-token-0123456789abcdef")
	if err := ensureFirstAdmin(ctx, svc, time.Millisecond, file, &bytes.Buffer{}, zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RotateAgent(ctx, tenantacc.FirstAdminName, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // every admin has expired
	var out, logs bytes.Buffer
	err := ensureFirstAdmin(ctx, svc, time.Hour, file, &out, zerolog.New(&logs))
	if err == nil || !strings.Contains(err.Error(), "delete the agent") || out.Len() != 0 || strings.Contains(logs.String(), "file-token") {
		t.Fatalf("want a refusal with the break-glass path and no output, got %v / %q / %q", err, out.String(), logs.String())
	}
}

func TestEnsureFirstAdmin_WorkingAdminIgnoresTheFile(t *testing.T) {
	ctx := context.Background()
	svc := firstAdminSvc(t)
	file := tokenFile(t, "file-token-0123456789abcdef")
	if err := ensureFirstAdmin(ctx, svc, 0, file, &bytes.Buffer{}, zerolog.Nop()); err != nil {
		t.Fatal(err)
	}
	rotated, err := svc.RotateAgent(ctx, tenantacc.FirstAdminName, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := ensureFirstAdmin(ctx, svc, 0, file, &out, zerolog.Nop()); err != nil || out.Len() != 0 {
		t.Fatalf("a start with a working admin: %v %q", err, out.String())
	}
	if _, ok := svc.Authenticate(ctx, rotated); !ok {
		t.Fatal("the rotated token stopped working")
	}
	if _, ok := svc.Authenticate(ctx, "file-token-0123456789abcdef"); ok {
		t.Fatal("the file's token came back")
	}
}
