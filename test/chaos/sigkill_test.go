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
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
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
		if err != nil {
			fmt.Printf("ERR %v\n", err)
			os.Exit(3)
		}
		// Invariant 1: only what Write returned is acknowledged.
		fmt.Printf("ACK %d\n", i+n)
		time.Sleep(12 * time.Millisecond)
	}
	fmt.Println("DONE")
}

func TestSIGKILLRecovery(t *testing.T) {
	ep := os.Getenv(envEP)
	if ep == "" {
		t.Skip(envEP + " not set")
	}
	if os.Getenv(envChild) != "" {
		t.Skip("child")
	}
	ctx := context.Background()
	c, err := storage.NewClient(ctx, option.WithEndpoint(ep), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	bucket := fmt.Sprintf("gcs-chaos-%d", time.Now().UnixNano())
	if err := c.Bucket(bucket).Create(ctx, "p", &storage.BucketAttrs{VersioningEnabled: true}); err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewSource(42))
	acked := 0 // records [0, acked) were reported stored by some child
	kills := 0
	for attempt := 0; attempt < 30 && acked < total; attempt++ {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChildWriter$", "-test.v")
		cmd.Env = append(os.Environ(), envChild+"=1", envBucket+"="+bucket, envStart+"="+strconv.Itoa(acked), "STORAGE_EMULATOR_HOST=")
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = io.Discard
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		killAt := time.Duration(350+rng.Intn(500)) * time.Millisecond
		timer := time.AfterFunc(killAt, func() { _ = syscall.Kill(cmd.Process.Pid, syscall.SIGKILL) })
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "ACK ") {
				n, _ := strconv.Atoi(strings.TrimPrefix(line, "ACK "))
				if n > acked {
					acked = n
				}
			}
			if strings.HasPrefix(line, "ERR ") {
				t.Fatalf("child: %s", line)
			}
		}
		killed := !timer.Stop()
		_ = cmd.Wait()
		if killed {
			kills++
		}
		verify(t, c, bucket, acked, false)
	}
	if kills == 0 {
		t.Fatal("no run was killed: the test proves nothing")
	}
	// A last run without a kill finishes the stream from the first unacked
	// record, as a restarted pipeline would.
	if acked < total {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChildWriter$", "-test.v")
		cmd.Env = append(os.Environ(), envChild+"=1", envBucket+"="+bucket, envStart+"="+strconv.Itoa(acked), "STORAGE_EMULATOR_HOST=")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("final run: %v\n%s", err, out)
		}
	}
	dups := verify(t, c, bucket, total, true)
	t.Logf("%d kills; %d records delivered more than once (the redelivery window of killed batches)", kills, dups)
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
