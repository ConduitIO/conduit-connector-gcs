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

package destination_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/conduitio/conduit-commons/opencdc"
	gcs "github.com/conduitio/conduit-connector-gcs"
	"github.com/conduitio/conduit-connector-gcs/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-objectstore/codes"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

// The tests that need fake-gcs-server read OBJECTSTORE_GCS_ENDPOINT, for
// example http://localhost:56241/storage/v1/. They skip without it. fake-gcs
// is the protocol oracle, not the service.
func endpoint(t *testing.T) string {
	t.Helper()
	ep := os.Getenv("OBJECTSTORE_GCS_ENDPOINT")
	if ep == "" {
		t.Skip("OBJECTSTORE_GCS_ENDPOINT not set")
	}
	t.Setenv("STORAGE_EMULATOR_HOST", "") // an ambient redirect is refused; the tests use the setting
	return ep
}

func rawClient(t *testing.T, ep string) *storage.Client {
	t.Helper()
	c, err := storage.NewClient(context.Background(), option.WithEndpoint(ep), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func newBucket(t *testing.T, c *storage.Client, versioned bool) string {
	t.Helper()
	name := fmt.Sprintf("gcs-conn-%d", time.Now().UnixNano())
	if err := c.Bucket(name).Create(context.Background(), "p", &storage.BucketAttrs{VersioningEnabled: versioned}); err != nil {
		t.Fatal(err)
	}
	return name
}

func open(t *testing.T, ep, bucket string, extra map[string]string) (sdk.Destination, error) {
	t.Helper()
	cfg := map[string]string{"bucket": bucket, "endpoint": ep, "format": "json", "prefix": "out"}
	for k, v := range extra {
		cfg[k] = v
	}
	d := destination.NewDestination()
	ctx := context.Background()
	if err := sdk.Util.ParseConfig(ctx, cfg, d.Config(), gcs.Connector.NewSpecification().DestinationParams); err != nil {
		return nil, err
	}
	if err := d.Open(ctx); err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = d.Teardown(ctx) })
	return d, nil
}

func rec(i int) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Position:  opencdc.Position(fmt.Sprintf("p%04d", i)),
		Key:       opencdc.RawData(fmt.Sprintf("k%d", i)),
		Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf("v%d", i))},
	}
}

func listAll(t *testing.T, c *storage.Client, bucket, prefix string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	it := c.Bucket(bucket).Objects(context.Background(), &storage.Query{Prefix: prefix})
	for {
		a, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		r, err := c.Bucket(bucket).Object(a.Name).NewReader(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(r)
		r.Close()
		out[a.Name] = b
	}
	return out
}

func wantCode(t *testing.T, err error, c codes.Code, prefix string) {
	t.Helper()
	if !codes.Is(err, c) || !strings.Contains(err.Error(), prefix) {
		t.Fatalf("err = %v, want %s", err, prefix)
	}
}

func TestOpen_ChecksAgainstTheEmulator(t *testing.T) {
	ep := endpoint(t)
	c := rawClient(t, ep)

	// An unprotected bucket is refused; the opt-in runs and the pin is the next refusal.
	un := newBucket(t, c, false)
	_, err := open(t, ep, un, map[string]string{"store.allowUnpinned": "true"})
	wantCode(t, err, codes.BucketUnprotected, "gcs.config.bucket_unprotected")
	if _, err := open(t, ep, un, map[string]string{"allowUnprotectedBucket": "true", "store.allowUnpinned": "true"}); err != nil {
		t.Fatalf("the opt-in must open: %v", err)
	}

	// A missing bucket is never created.
	_, err = open(t, ep, "no-such-bucket-"+fmt.Sprint(time.Now().UnixNano()), map[string]string{"store.allowUnpinned": "true"})
	wantCode(t, err, codes.BucketMissing, "gcs.destination.bucket_missing")

	// No pin configured.
	b := newBucket(t, c, true)
	_, err = open(t, ep, b, nil)
	wantCode(t, err, codes.StoreUnpinned, "gcs.config.store_unpinned")
}

func TestPinLifecycle_RecreatedBucketIsRefused(t *testing.T) {
	ep := endpoint(t)
	c := rawClient(t, ep)
	bucket := newBucket(t, c, true)

	// First run creates the pin.
	if _, err := open(t, ep, bucket, map[string]string{"store.createPin": "true"}); err != nil {
		t.Fatal(err)
	}
	body, id := readPin(t, c, bucket)
	pin := body + "." + id

	// Later runs with the pin open.
	d, err := open(t, ep, bucket, map[string]string{"store.expectedPin": pin})
	if err != nil {
		t.Fatal(err)
	}
	n, err := d.Write(context.Background(), []opencdc.Record{rec(1), rec(2)})
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}

	// The bucket is deleted and recreated empty (case 3): refused.
	deleteBucket(t, c, bucket)
	if err := c.Bucket(bucket).Create(context.Background(), "p", &storage.BucketAttrs{VersioningEnabled: true}); err != nil {
		t.Fatal(err)
	}
	_, err = open(t, ep, bucket, map[string]string{"store.expectedPin": pin})
	wantCode(t, err, codes.BucketReplaced, "gcs.destination.bucket_replaced")

	// A restore that rewrites the pin object: same UUID, new generation (case 17).
	restored := newBucket(t, c, true)
	w := c.Bucket(restored).Object("out/_conduit/pin").NewWriter(context.Background())
	_, _ = w.Write([]byte(body))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = open(t, ep, restored, map[string]string{"store.expectedPin": pin})
	wantCode(t, err, codes.StoreRestoredSuspected, "gcs.destination.store_restored_suspected")
}

func readPin(t *testing.T, c *storage.Client, bucket string) (string, string) {
	t.Helper()
	o := c.Bucket(bucket).Object("out/_conduit/pin")
	a, err := o.Attrs(context.Background())
	if err != nil {
		t.Fatalf("no pin object: %v", err)
	}
	r, err := o.NewReader(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, _ := io.ReadAll(r)
	return string(b), fmt.Sprint(a.Generation)
}

func deleteBucket(t *testing.T, c *storage.Client, bucket string) {
	t.Helper()
	ctx := context.Background()
	it := c.Bucket(bucket).Objects(ctx, &storage.Query{Versions: true})
	for {
		a, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Bucket(bucket).Object(a.Name).Generation(a.Generation).Delete(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Bucket(bucket).Delete(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWrite_StoresEveryRecordAndPartitions(t *testing.T) {
	ep := endpoint(t)
	c := rawClient(t, ep)
	bucket := newBucket(t, c, true)
	d, err := open(t, ep, bucket, map[string]string{"store.allowUnpinned": "true", "partitioner": "default"})
	if err != nil {
		t.Fatal(err)
	}
	mk := func(i int, col, part string) opencdc.Record {
		r := rec(i)
		r.Metadata = opencdc.Metadata{opencdc.MetadataCollection: col, "kafka.partition": part}
		return r
	}
	recs := []opencdc.Record{mk(0, "orders", "0"), mk(1, "orders", "1"), mk(2, "orders", "0"), mk(3, "pay", "0")}
	n, err := d.Write(context.Background(), recs)
	if err != nil || n != 4 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	objs := listAll(t, c, bucket, "out/")
	var dirs []string
	positions := map[string]int{}
	for k, v := range objs {
		if strings.Contains(k, "_conduit/") {
			continue
		}
		dirs = append(dirs, k[:strings.LastIndex(k, "/")])
		for i := range 4 {
			if bytes.Contains(v, []byte(fmt.Sprintf("p%04d", i))) {
				positions[fmt.Sprint(i)]++
			}
		}
	}
	if len(dirs) != 3 {
		t.Fatalf("directories %v, want 3 (orders/0, orders/1, pay/0)", dirs)
	}
	for i := range 4 {
		if positions[fmt.Sprint(i)] != 1 {
			t.Fatalf("record %d stored %d times", i, positions[fmt.Sprint(i)])
		}
	}

	// A record the format refuses bounds the batch: records before it are
	// stored and acked, it and the ones after are not.
	d2, err := open(t, ep, bucket, map[string]string{"store.allowUnpinned": "true", "format": "bytearray", "prefix": "ba"})
	if err != nil {
		t.Fatal(err)
	}
	tomb := rec(11)
	tomb.Payload.After = nil
	n, err = d2.Write(context.Background(), []opencdc.Record{rec(10), tomb, rec(12)})
	wantCode(t, err, codes.NullValue, "gcs.destination.null_value")
	if n != 1 {
		t.Fatalf("n = %d, want 1", n)
	}
}
