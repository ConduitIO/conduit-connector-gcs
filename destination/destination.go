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

package destination

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cloud.google.com/go/storage"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/format"
	"github.com/conduitio/conduit-objectstore/gocloudstore"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/openchecks"
	"github.com/conduitio/conduit-objectstore/partitioner"
	"github.com/conduitio/conduit-objectstore/writer"
)

// Default batching, as in the S3 connector. The design proposes 10,000 records
// and 5 s for Parquet; they stay unset until a committed benchi run supports
// them (O6).
const (
	defaultBatchSize  = 1000
	defaultBatchDelay = 1 * time.Second
)

// Destination writes records to a GCS bucket.
type Destination struct {
	sdk.UnimplementedDestination

	config Config
	client *storage.Client
	writer *writer.Writer
}

// NewDestination returns the destination with the SDK middleware.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{
		config: Config{
			DefaultDestinationMiddleware: sdk.DefaultDestinationMiddleware{
				DestinationWithBatch: sdk.DestinationWithBatch{BatchSize: defaultBatchSize, BatchDelay: defaultBatchDelay},
			},
		},
	})
}

// Config implements sdk.Destination.
func (d *Destination) Config() sdk.DestinationConfig { return &d.config }

// Open builds the client from explicit credentials, shows the bucket safe
// (openchecks) and prepares the writer. It refuses, with a coded error, any
// bucket it cannot show safe.
func (d *Destination) Open(ctx context.Context) error {
	enc, err := d.config.Encoder()
	if err != nil {
		return err
	}
	if d.config.ParquetLayout == string(format.LayoutTyped) {
		enc, err = enc.WithTyped(format.NewTyped(Family, resolveSchema, d.config.ParquetIncludeBefore))
		if err != nil {
			return err
		}
	}
	part, err := partitioner.New(d.config.PartitionerConfig())
	if err != nil {
		return err
	}

	client, err := newClient(ctx, &d.config)
	if err != nil {
		return err
	}
	d.client = client
	st, err := gocloudstore.New(ctx, client, d.config.Bucket, 0)
	if err != nil {
		return err
	}

	logger := sdk.Logger(ctx)
	if _, err := openchecks.Run(ctx, st, openchecks.Options{
		Family:                 Family,
		Prefix:                 d.config.Prefix,
		AllowUnprotectedBucket: d.config.AllowUnprotectedBucket,
		ExpectedPin:            d.config.StoreExpectedPin,
		CreatePin:              d.config.StoreCreatePin,
		AllowUnpinned:          d.config.StoreAllowUnpinned,
		Warn:                   func(msg string) { logger.Warn().Str("bucket", d.config.Bucket).Msg(msg) },
	}); err != nil {
		return err
	}

	namer, err := keys.NewNamer(d.config.Prefix, nil)
	if err != nil {
		return err
	}
	d.writer, err = writer.New(writer.Config{
		Family:     Family,
		Store:      st,
		Encoder:    enc,
		Partition:  part,
		Namer:      namer,
		MaxBytes:   d.config.FileMaxBytes,
		MaxRecords: d.config.FileMaxRecords,
	})
	return err
}

// resolveSchema fetches an Avro schema from the schema registry the pipeline
// uses.
func resolveSchema(subject string, version int) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := schema.Get(ctx, subject, version)
	if err != nil {
		return nil, err
	}
	if s.Type.String() != "avro" {
		return nil, codes.New(Family, codes.SchemaUnsupported, "the schema %q version %d is %s; the typed layout supports Avro", subject, version, s.Type)
	}
	return s.Bytes, nil
}

// Write stores the records and returns how many, from the start of the slice,
// are durably stored: the SDK acks exactly those and nacks the rest with the
// error. The count is the core's rule (conduit-objectstore/writer).
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	// Invariant 1: n comes from the writer, which counts a record only after
	// GCS confirmed its object.
	n, err := d.writer.Write(ctx, records)
	if err != nil {
		return n, fmt.Errorf("gcs: %w", err)
	}
	return n, nil
}

// Teardown closes the client.
func (d *Destination) Teardown(_ context.Context) error {
	if d.client == nil {
		return nil
	}
	return errors.Join(d.client.Close())
}
