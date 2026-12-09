// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package chaos kills the destination with SIGKILL while it writes and checks
// the delivery invariants on recovery:
//
//   - invariant 1: every record the destination reported as stored is in the
//     bucket;
//   - invariant 3: after restart and redelivery of what was not acknowledged,
//     every record is in the bucket at least once;
//   - invariant 7: no kill leaves a partial object: every object is complete
//     and parses.
//
// The child is this test binary re-executed. It needs fake-gcs-server
// (OBJECTSTORE_GCS_ENDPOINT); the test skips without it.
package chaos

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/conduitio/conduit-commons/opencdc"
	gcs "github.com/conduitio/conduit-connector-gcs"
	"github.com/conduitio/conduit-connector-gcs/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const (
	envChild  = "GCS_CHAOS_CHILD"
	envBucket = "GCS_CHAOS_BUCKET"
	envStart  = "GCS_CHAOS_START"
	envEP     = "OBJECTSTORE_GCS_ENDPOINT"

	total     = 6000
	batchSize = 40
)

func rec(i int) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Position:  opencdc.Position(fmt.Sprintf("p%06d", i)),
		Key:       opencdc.RawData(fmt.Sprintf("k%d", i)),
		Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf("v%d", i))},
	}
}

// TestChildWriter is the process the parent kills. It writes records from
// $GCS_CHAOS_START in batches and prints "ACK <n>" after each Write returns
// n, where n counts records from the start of the stream.
func TestChildWriter(t *testing.T) {
	if os.Getenv(envChild) == "" {
		t.Skip("child of TestSIGKILLRecovery")
	}
	ctx := context.Background()
	start, _ := strconv.Atoi(os.Getenv(envStart))
	d := destination.NewDestination()
	cfg := map[string]string{"bucket": os.Getenv(envBucket), "endpoint": os.Getenv(envEP), "format": "json", "prefix": "out", "store.allowUnpinned": "true"}
	if err := sdk.Util.ParseConfig(ctx, cfg, d.Config(), gcs.Connector.NewSpecification().DestinationParams); err != nil {
		t.Fatal(err)
	}
	if err := d.Open(ctx); err != nil {
		t.Fatal(err)
	}
	for i := start; i < total; i += batchSize {
		end := min(i+batchSize, total)
		recs := make([]opencdc.Record, 0, end-i)
		for j := i; j < end; j++ {
			recs = append(recs, rec(j))
		}
		n, err := d.Write(ctx, recs)
		// Invariant 1: only what Write returned is acknowledged, also when it
		// returns an error: the SDK acks records [0, n) and nacks the rest.
		fmt.Printf("ACK %d\n", i+n)
		if err != nil {
			fmt.Printf("ERR %v\n", err)
			os.Exit(3)
		}
		time.Sleep(12 * time.Millisecond)
	}
	fmt.Println("DONE")
}

// child is one run of the destination process.
type child struct {
	cmd   *exec.Cmd
	out   *bufio.Scanner
	acked int
	err   string
}

func startChild(t *testing.T, endpoint, bucket string, start int) *child {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestChildWriter$", "-test.v")
	cmd.Env = append(os.Environ(), envChild+"=1", envBucket+"="+bucket, envStart+"="+strconv.Itoa(start), envEP+"="+endpoint, "STORAGE_EMULATOR_HOST=")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return &child{cmd: cmd, out: bufio.NewScanner(out), acked: start}
}

// drain reads the child's output until it exits and returns how many records
// it acknowledged (counted from the start of the stream).
func (c *child) drain() {
	for c.out.Scan() {
		line := c.out.Text()
		if strings.HasPrefix(line, "ACK ") {
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "ACK "))
			if n > c.acked {
				c.acked = n
			}
		}
		if strings.HasPrefix(line, "ERR ") {
			c.err = line
		}
	}
	_ = c.cmd.Wait()
}

func newChaosBucket(t *testing.T, ep string) (*storage.Client, string) {
	t.Helper()
	ctx := context.Background()
	c, err := storage.NewClient(ctx, option.WithEndpoint(ep), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	bucket := fmt.Sprintf("gcs-chaos-%d", time.Now().UnixNano())
	if err := c.Bucket(bucket).Create(ctx, "p", &storage.BucketAttrs{VersioningEnabled: true}); err != nil {
		t.Fatal(err)
	}
	return c, bucket
}

// finish runs the destination to the end with no fault, as a restarted
// pipeline would, from the first unacknowledged record.
func finish(t *testing.T, ep, bucket string, acked int) {
	t.Helper()
	if acked >= total {
		return
	}
	ch := startChild(t, ep, bucket, acked)
	ch.drain()
	if ch.err != "" || ch.acked != total {
		t.Fatalf("the restart did not finish: acked %d of %d, %s (a restart must not halt, for example on key_exists)", ch.acked, total, ch.err)
	}
}

// TestSIGKILLAfterObjectStoredBeforeAck makes the crash window deterministic: a
// proxy between the child and the store kills the child with SIGKILL when the
// store has answered the Nth upload with success, before the answer reaches
// the child. The object is stored and never acknowledged: the window of D5.
// After the restart nothing is lost, the batch is delivered twice (a duplicate
// in a new object, never a halt on key_exists), and no object is partial.
func TestSIGKILLAfterObjectStoredBeforeAck(t *testing.T) {
	ep := os.Getenv(envEP)
	if ep == "" {
		t.Skip(envEP + " not set")
	}
	for _, killAt := range []int{1, 4, 9} {
		t.Run(fmt.Sprintf("kill-at-upload-%d", killAt), func(t *testing.T) {
			c, bucket := newChaosBucket(t, ep)
			p := newFaultProxy(t, ep)
			p.killAt.Store(int64(killAt))
			ch := startChild(t, p.url(), bucket, 0)
			p.setChild(ch.cmd.Process.Pid)
			ch.drain()
			if !p.killed.Load() {
				t.Fatal("the proxy never killed the child: the test proves nothing")
			}
			if ch.acked >= total {
				t.Fatal("the child finished")
			}
			// The killed upload was stored; the child never acked it.
			stored := verify(t, c, bucket, ch.acked, false)
			_ = stored
			finish(t, ep, bucket, ch.acked)
			dups := verify(t, c, bucket, total, true)
			if dups == 0 {
				t.Fatal("no record was delivered twice: the stored-but-unacknowledged batch was not redelivered, so the window was not hit")
			}
			t.Logf("killed after upload %d: %d records delivered twice, none lost", killAt, dups)
		})
	}
}

// TestStoreRejectsAnUpload: the store refuses the Nth upload (403, not
// forwarded). Write must report only the records stored before it, so the
// SDK acks nothing that is not in the bucket (invariant 1). A writer that
// counted records before the store confirmed them would ack the refused batch
// and this test would find it missing.
func TestStoreRejectsAnUpload(t *testing.T) {
	ep := os.Getenv(envEP)
	if ep == "" {
		t.Skip(envEP + " not set")
	}
	for _, failAt := range []int{1, 3, 7} {
		t.Run(fmt.Sprintf("reject-upload-%d", failAt), func(t *testing.T) {
			c, bucket := newChaosBucket(t, ep)
			p := newFaultProxy(t, ep)
			p.failAt.Store(int64(failAt))
			ch := startChild(t, p.url(), bucket, 0)
			ch.drain()
			if ch.err == "" {
				t.Fatal("the destination did not report the refused upload")
			}
			if !strings.Contains(ch.err, "gcs.destination.store_denied") {
				t.Fatalf("the refusal must carry a stable code: %s", ch.err)
			}
			if want := (failAt - 1) * batchSize; ch.acked != want {
				t.Fatalf("acked %d records, want %d: only the batches before the refused one are stored", ch.acked, want)
			}
			verify(t, c, bucket, ch.acked, false) // every acked record is in the bucket
			finish(t, ep, bucket, ch.acked)
			verify(t, c, bucket, total, true)
		})
	}
}

// faultProxy sits between the child and the store.
type faultProxy struct {
	srv    *httptest.Server
	rp     *httputil.ReverseProxy
	target *url.URL
	// killAt: SIGKILL the child when the store has answered the Nth upload
	// with success, before relaying the answer. failAt: answer the Nth upload
	// with 403 without forwarding it.
	killAt, failAt atomic.Int64
	count          atomic.Int64
	pid            atomic.Int64
	killed         atomic.Bool
}

type ctxKey struct{}

func newFaultProxy(t *testing.T, ep string) *faultProxy {
	t.Helper()
	target, err := url.Parse(ep)
	if err != nil {
		t.Fatal(err)
	}
	p := &faultProxy{target: &url.URL{Scheme: target.Scheme, Host: target.Host}}
	p.rp = httputil.NewSingleHostReverseProxy(p.target)
	p.rp.ModifyResponse = func(resp *http.Response) error {
		// fake-gcs answers with its own external URL in resumable session
		// locations; keep the child on the proxy.
		if loc := resp.Header.Get("Location"); loc != "" {
			resp.Header.Set("Location", strings.Replace(loc, p.target.Host, p.srv.Listener.Addr().String(), 1))
		}
		if n, ok := resp.Request.Context().Value(ctxKey{}).(int64); ok && n == p.killAt.Load() && resp.StatusCode == http.StatusOK {
			p.killed.Store(true)
			_ = syscall.Kill(int(p.pid.Load()), syscall.SIGKILL)
			return errors.New("the child was killed before this answer reached it")
		}
		return nil
	}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") {
			n := p.count.Add(1)
			if n == p.failAt.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), ctxKey{}, n))
		}
		p.rp.ServeHTTP(w, r)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *faultProxy) url() string      { return p.srv.URL + "/storage/v1/" }
func (p *faultProxy) setChild(pid int) { p.pid.Store(int64(pid)) }

// TestSIGKILLRecovery kills the destination at random instants.
func TestSIGKILLRecovery(t *testing.T) {
	ep := os.Getenv(envEP)
	if ep == "" {
		t.Skip(envEP + " not set")
	}
	if os.Getenv(envChild) != "" {
		t.Skip("child")
	}
	c, bucket := newChaosBucket(t, ep)

	rng := rand.New(rand.NewSource(42))
	acked := 0 // records [0, acked) were reported stored by some child
	kills := 0
	for attempt := 0; attempt < 30 && acked < total; attempt++ {
		ch := startChild(t, ep, bucket, acked)
		killAt := time.Duration(350+rng.Intn(500)) * time.Millisecond
		timer := time.AfterFunc(killAt, func() { _ = syscall.Kill(ch.cmd.Process.Pid, syscall.SIGKILL) })
		ch.drain()
		if !timer.Stop() {
			kills++
		}
		if ch.err != "" {
			t.Fatalf("child: %s", ch.err)
		}
		acked = ch.acked
		verify(t, c, bucket, acked, false)
	}
	if kills == 0 {
		t.Fatal("no run was killed: the test proves nothing")
	}
	finish(t, ep, bucket, acked)
	dups := verify(t, c, bucket, total, true)
	t.Logf("%d kills; %d records delivered more than once", kills, dups)
}

// verify checks that records [0, upTo) are stored, that no object is partial,
// and returns how many records are stored more than once. every: all of
// [0, total) must be present at least once.
func verify(t *testing.T, c *storage.Client, bucket string, upTo int, every bool) int {
	t.Helper()
	ctx := context.Background()
	seen := map[int]int{}
	it := c.Bucket(bucket).Objects(ctx, &storage.Query{Prefix: "out/"})
	for {
		a, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		r, err := c.Bucket(bucket).Object(a.Name).NewReader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(r)
		r.Close()
		if len(b) == 0 || b[len(b)-1] != '\n' {
			t.Fatalf("object %s is partial (%d bytes, no final newline)", a.Name, len(b))
		}
		for _, line := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
			var o struct {
				Position string `json:"position"`
			}
			if err := json.Unmarshal(line, &o); err != nil {
				t.Fatalf("object %s holds a line that does not parse: %v", a.Name, err)
			}
			i, _ := strconv.Atoi(strings.TrimPrefix(o.Position, "p"))
			seen[i]++
		}
	}
	for i := 0; i < upTo; i++ {
		if seen[i] == 0 {
			t.Fatalf("record %d was reported stored (or must be delivered) and is not in the bucket", i)
		}
	}
	if every {
		for i := 0; i < total; i++ {
			if seen[i] == 0 {
				t.Fatalf("record %d is missing after recovery", i)
			}
		}
	}
	dups := 0
	for _, n := range seen {
		if n > 1 {
			dups++
		}
	}
	return dups
}
