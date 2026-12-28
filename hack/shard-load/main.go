// Command shard-load is the test of `serve-snapshots -shards` on a cluster (ADR-073,
// phase 4). It runs inside the cluster and does what agents do.
//
//	verify  agents save, change and forget notes; after each one that is confirmed,
//	        every replica is asked for it at once. Trouble is made from outside
//	        (pods killed, networks cut) while it runs.
//	bench   agents search as fast as they can, each search with a text of its own.
//
// The admin token comes on stdin. It makes its tenants and agents itself.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	mode     = flag.String("mode", "verify", "verify or bench")
	service  = flag.String("service", "", "host:port of the Service")
	replicas = flag.String("replicas", "", "DNS name that resolves to every replica")
	port     = flag.String("port", "8443", "the replicas' port")
	name     = flag.String("server-name", "", "name in the server's certificate")
	certs    = flag.String("tls-dir", "/tls", "folder with tls.crt, tls.key and ca.crt")
	tenants  = flag.Int("tenants", 24, "how many tenants")
	keys     = flag.Int("keys", 2, "verify: notes that change in each tenant, one agent for each")
	notes    = flag.Int("notes", 200, "bench: notes in each tenant")
	at       = flag.Int("at-once", 16, "bench: searches at once")
	runFor   = flag.Duration("for", time.Minute, "how long")
	prefix   = flag.String("prefix", "load", "begins the names of tenants and agents")
)

type tenant struct{ key, token string }

func client(addr string) *http.Client {
	pair, err := tls.LoadX509KeyPair(filepath.Join(*certs, "tls.crt"), filepath.Join(*certs, "tls.key"))
	fatal(err)
	ca, err := os.ReadFile(filepath.Join(*certs, "ca.crt"))
	fatal(err)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	d := &net.Dialer{Timeout: 3 * time.Second}
	return &http.Client{Timeout: 100 * time.Second, Transport: &http.Transport{
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}, RootCAs: pool, ServerName: *name},
		MaxIdleConnsPerHost: 64,
		DialContext:         func(ctx context.Context, n, _ string) (net.Conn, error) { return d.DialContext(ctx, n, addr) },
	}}
}

func fatal(err error) {
	if err != nil {
		fmt.Println("fatal:", err)
		os.Exit(1)
	}
}

// post sends one MCP message and returns the text of a tool's answer.
func post(c *http.Client, path, token, session string, msg map[string]any) (text string, isErr bool, sid string, err error) {
	b, _ := json.Marshal(msg)
	req, _ := http.NewRequest("POST", "https://"+*name+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer "+token)
	if session != "" {
		req.Header.Set("Mcp-Session-Id", session)
	}
	resp, err := c.Do(req)
	if err != nil {
		return "", false, "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, "", err
	}
	if resp.StatusCode >= 300 {
		return "", false, "", fmt.Errorf("status %d: %.200s", resp.StatusCode, raw)
	}
	var out struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	_ = json.Unmarshal(raw, &out)
	for _, p := range out.Result.Content {
		text += p.Text + "\n"
	}
	return text, out.Result.IsError, resp.Header.Get("Mcp-Session-Id"), nil
}

func tool(c *http.Client, path, token, session, tool string, args map[string]any) (string, bool, error) {
	t, bad, _, err := post(c, path, token, session, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": tool, "arguments": args}})
	return t, bad, err
}

func toolWithin(d time.Duration, c *http.Client, path, token, name string, args map[string]any) (string, bool, error) {
	near := *c
	near.Timeout = d
	return tool(&near, path, token, "", name, args)
}

func setup(c *http.Client, admin string) []tenant {
	_, _, sid, err := post(c, "/mcp/admin", admin, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "shard-load", "version": "1"}}})
	fatal(err)
	do := func(name string, args map[string]any) string {
		out, bad, err := tool(c, "/mcp/admin", admin, sid, name, args)
		if bad {
			err = fmt.Errorf("%s: %s", name, out)
		}
		fatal(err)
		return out
	}
	out := make([]tenant, *tenants)
	for i := range out {
		key := fmt.Sprintf("%s-%d", *prefix, i)
		do("tenant_create", map[string]any{"tenant": key})
		var made struct{ Token string }
		fatal(json.Unmarshal([]byte(do("agent_create", map[string]any{"agent": key + "-bot", "tenants": key, "ttl": "24h"})), &made))
		out[i] = tenant{key, made.Token}
	}
	time.Sleep(5 * time.Second) // every replica has read of them
	return out
}

func save(c *http.Client, t tenant, key, text string) (string, bool, error) {
	return tool(c, "/mcp/t/"+t.key, t.token, "", "remember", map[string]any{"project": "p", "name": key, "description": "about " + key, "type": "project", "text": text})
}

// times collects durations.
type times struct {
	mu sync.Mutex
	d  []time.Duration
}

func (t *times) add(d time.Duration) { t.mu.Lock(); t.d = append(t.d, d); t.mu.Unlock() }
func (t *times) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.d) == 0 {
		return "none"
	}
	slices.Sort(t.d)
	at := func(p float64) time.Duration {
		return t.d[min(len(t.d)-1, int(p*float64(len(t.d))))].Round(time.Millisecond)
	}
	return fmt.Sprintf("n=%d p50=%s p95=%s p99=%s max=%s", len(t.d), at(.5), at(.95), at(.99), at(1))
}

// fleet is the replicas as DNS has them.
type fleet struct {
	mu     sync.Mutex
	m      map[string]*http.Client
	silent map[string]time.Time // until when a replica that did not answer is not asked
}

func (f *fleet) skip(ip string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.silent == nil {
		f.silent = map[string]time.Time{}
	}
	f.silent[ip] = time.Now().Add(10 * time.Second)
}

func (f *fleet) look() {
	ips, err := net.LookupHost(*replicas)
	if err != nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	next := map[string]*http.Client{}
	for _, ip := range ips {
		if next[ip] = f.m[ip]; next[ip] == nil {
			next[ip] = client(net.JoinHostPort(ip, *port))
		}
	}
	f.m = next
}

func (f *fleet) all() map[string]*http.Client {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]*http.Client{}
	for k, v := range f.m {
		if time.Now().After(f.silent[k]) {
			out[k] = v
		}
	}
	return out
}

const staleNote = "may be out of date"

func verify(ts []tenant) bool {
	f := &fleet{}
	f.look()
	ctx, cancel := context.WithTimeout(context.Background(), *runFor)
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			time.Sleep(time.Second)
			f.look()
		}
	}()
	var slow atomic.Int64 // searches of agents over a second
	var confirmed, unsure, refused, noConn, checks, stale, noAnswer, wrong, unchecked atomic.Int64
	var saves, searches times
	report := func() string {
		return fmt.Sprintf("replicas=%d saves: confirmed=%d unsure=%d refused=%d no-connection=%d | searches failed=%d over-1s=%d | checks: %d (replica silent: %d) stale=%d WRONG=%d", len(f.all()),
			confirmed.Load(), unsure.Load(), refused.Load(), noConn.Load(), noAnswer.Load(), slow.Load(), checks.Load(), unchecked.Load(), stale.Load(), wrong.Load())
	}
	var wg sync.WaitGroup
	for _, t := range ts {
		for k := range *keys {
			wg.Add(1)
			go func() {
				defer wg.Done()
				key := fmt.Sprint("k", k)
				c := client(*service) // as an agent: one address, and a connection that is kept
				for n := 1; ctx.Err() == nil; n++ {
					gone := n > 1 && rand.Intn(8) == 0
					want := fmt.Sprintf("%s/%s write %d.", t.key, key, n)
					started := time.Now()
					var out string
					var bad bool
					var err error
					if gone {
						out, bad, err = tool(c, "/mcp/t/"+t.key, t.token, "", "forget", map[string]any{"project": "p", "name": key})
						if bad && (strings.Contains(out, "no memory") || strings.Contains(out, "no map named")) {
							continue // it was forgotten already
						}
					} else {
						out, bad, err = save(c, t, key, want)
					}
					switch {
					case err != nil:
						noConn.Add(1)
						time.Sleep(200 * time.Millisecond)
						continue
					case bad && strings.Contains(out, "may or may not"):
						unsure.Add(1)
						continue
					case bad:
						if refused.Add(1) <= 5 {
							fmt.Printf("refused: %.300s\n", out)
						}
						time.Sleep(200 * time.Millisecond)
						continue
					}
					confirmed.Add(1)
					if d := time.Since(started); true {
						saves.add(d)
						if d > 2*time.Second {
							fmt.Printf("%s slow save: %s %s\n", time.Now().UTC().Format("15:04:05"), t.key, d.Round(100*time.Millisecond))
						}
					}
					// The agent's own search, which is what it would wait for.
					began := time.Now()
					if got, bad, err := tool(c, "/mcp/t/"+t.key, t.token, "", "recall", map[string]any{}); err != nil || bad {
						noAnswer.Add(1)
					} else {
						_ = got
						d := time.Since(began)
						if searches.add(d); d > time.Second {
							slow.Add(1)
						}
					}
					var each sync.WaitGroup
					for ip, r := range f.all() {
						each.Add(1)
						go func() {
							defer each.Done()
							got, bad, err := toolWithin(2*time.Second, r, "/mcp/t/"+t.key, t.token, "recall", map[string]any{})
							if err != nil || bad {
								unchecked.Add(1) // a replica that is dead or cut off
								f.skip(ip)
								return
							}
							checks.Add(1)
							has := strings.Contains(got, want)
							if gone {
								has = !strings.Contains(got, t.key+"/"+key+" write")
							}
							if strings.Contains(got, staleNote) {
								stale.Add(1)
							} else if !has {
								if wrong.Add(1) <= 20 {
									fmt.Printf("WRONG: through %s, after %q (forgotten: %v) was confirmed: %.600s\n", ip, want, gone, got)
								}
							}
						}()
					}
					each.Wait()
				}
			}()
		}
	}
	for ctx.Err() == nil {
		time.Sleep(5 * time.Second)
		fmt.Println(time.Now().UTC().Format("15:04:05"), report())
	}
	wg.Wait()
	fmt.Println("RESULT", report())
	fmt.Println("RESULT saves   ", &saves)
	fmt.Println("RESULT searches", &searches)
	return wrong.Load() == 0
}

var words = strings.Fields("deploy rollback cluster database index search memory network certificate token gateway replica shard lease latency budget release audit incident customer invoice contract meeting travel recipe garden music history planet river mountain engine battery sensor camera")

func sentence(n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = words[rand.Intn(len(words))]
	}
	return strings.Join(out, " ")
}

func bench(svc *http.Client, ts []tenant) bool {
	var wg sync.WaitGroup
	var failed atomic.Int64
	var saves times
	gate := make(chan struct{}, 24)
	began := time.Now()
	for _, t := range ts {
		for i := range *notes {
			wg.Add(1)
			gate <- struct{}{}
			go func() {
				defer func() { <-gate; wg.Done() }()
				at := time.Now()
				if out, bad, err := save(svc, t, fmt.Sprint("n", i), sentence(40)); err != nil || bad {
					if failed.Add(1) <= 3 {
						fmt.Printf("save failed: %v %.200s\n", err, out)
					}
					return
				}
				saves.add(time.Since(at))
			}()
		}
	}
	wg.Wait()
	fmt.Printf("RESULT filled in %s, %d failed; saves %s\n", time.Since(began).Round(time.Second), failed.Load(), &saves)

	var found times
	failed.Store(0)
	ctx, cancel := context.WithTimeout(context.Background(), *runFor)
	defer cancel()
	began = time.Now()
	for range *at {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := client(*service) // connections of its own, so that the Service spreads them
			for ctx.Err() == nil {
				t := ts[rand.Intn(len(ts))]
				at := time.Now()
				out, bad, err := tool(c, "/mcp/t/"+t.key, t.token, "", "recall", map[string]any{"query": sentence(8)})
				if err != nil || bad || !strings.Contains(out, "text") {
					if failed.Add(1) <= 3 {
						fmt.Printf("search failed: %v %.200s\n", err, out)
					}
					continue
				}
				found.add(time.Since(at))
			}
		}()
	}
	wg.Wait()
	n := len(found.d)
	fmt.Printf("RESULT at-once=%d searches/s=%.1f failed=%d %s\n", *at, float64(n)/time.Since(began).Seconds(), failed.Load(), &found)
	return failed.Load() == 0
}

func main() {
	flag.Parse()
	in := bufio.NewReader(os.Stdin)
	admin, _ := in.ReadString('\n')
	svc := client(*service)
	ts := setup(svc, strings.TrimSpace(admin))
	fmt.Printf("%d tenants are ready\n", len(ts))
	ok := false
	if *mode == "bench" {
		ok = bench(svc, ts)
	} else {
		ok = verify(ts)
	}
	if !ok {
		fmt.Println("FAILED")
		os.Exit(1)
	}
	fmt.Println("PASSED")
}
