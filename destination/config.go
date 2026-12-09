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
	"encoding/json"
	"net/url"
	"strings"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/format"
	"github.com/conduitio/conduit-objectstore/gocloudstore"
	"github.com/conduitio/conduit-objectstore/partitioner"
)

// Family names the connector in error codes: "gcs.destination.key_exists".
const Family = "gcs"

// Stable codes of the validation errors of this connector, "gcs.config.<code>".
const (
	codeInvalidFormat    codes.Code = "invalid_format"
	codeInvalidEndpoint  codes.Code = "invalid_endpoint"
	codeInvalidPrefix    codes.Code = "invalid_prefix"
	codeInvalidFileLimit codes.Code = "invalid_file_limit"
	codePinSettings      codes.Code = "pin_settings_conflict"
)

func configErr(c codes.Code, format string, args ...any) error {
	return codes.NewConfig(Family, c, format, args...)
}

// Config is the destination configuration.
type Config struct {
	sdk.DefaultDestinationMiddleware

	// The GCS bucket. It must exist: the connector never creates it.
	Bucket string `json:"bucket" validate:"required"`
	// Key prefix of every object, without leading or trailing slash.
	Prefix string `json:"prefix"`
	// The service account key (the JSON file's content). Only a key whose
	// type is service_account is accepted. A credentials file path, an
	// external_account or authorized_user configuration, Application Default
	// Credentials and the metadata server are refused: they are ambient, and a
	// pipeline author must not act as the Conduit host.
	CredentialsJSON string `json:"credentialsJSON"`
	// A custom endpoint, for fake-gcs-server or a private endpoint, for
	// example http://localhost:4443/storage/v1/. Without credentialsJSON the
	// requests are unauthenticated, which only an emulator accepts.
	Endpoint string `json:"endpoint"`

	// The object format: json (one OpenCDC-shaped JSON object per line),
	// bytearray (the payload bytes followed by format.bytearray.separator) or
	// parquet.
	Format format.Format `json:"format" validate:"required,inclusion=parquet|json|bytearray"`
	// Written after every record by format bytearray; \n, \r, \t and \\ are
	// resolved.
	BytearraySeparator string `json:"format.bytearray.separator" default:"\\n"`
	// File extension of bytearray objects.
	BytearrayExtension string `json:"format.bytearray.extension" default:".bin"`
	// Parquet layout: "opencdc" (operation, position, payload, key, metadata
	// as strings) or "typed" (the record's schema as typed columns plus the
	// _conduit_* row columns; every record needs a schema).
	ParquetLayout string `json:"format.parquet.layout" default:"opencdc" validate:"inclusion=opencdc|typed"`
	// Adds the _conduit_before struct column to the typed layout.
	ParquetIncludeBefore bool `json:"format.parquet.includeBefore"`
	// Compression: none or gzip for json and bytearray; none, gzip, snappy or
	// zstd for parquet. Empty is the format's default.
	Compression string `json:"compression"`

	// The directory layout under the prefix: none, default, field, time,
	// hourly or daily. See the S3 connector's documentation; the layouts are
	// the same.
	Partitioner                   string        `json:"partitioner" default:"none" validate:"inclusion=none|default|field|time|hourly|daily"`
	PartitionerFields             []string      `json:"partitioner.fields"`
	PartitionerPathFormat         string        `json:"partitioner.pathFormat"`
	PartitionerDuration           time.Duration `json:"partitioner.duration"`
	PartitionerTimezone           string        `json:"partitioner.timezone" default:"UTC"`
	PartitionerTimestampExtractor string        `json:"partitioner.timestampExtractor" default:"record" validate:"inclusion=record|recordField|wallclock"`
	PartitionerTimestampField     string        `json:"partitioner.timestampField"`

	// Rolls an object over at this many uncompressed bytes. 0 selects the
	// format's default (128 MiB parquet, 64 MiB otherwise). Refused above the
	// store's bound of 256 MiB.
	FileMaxBytes int64 `json:"file.maxBytes"`
	// Rolls an object over at this many records. 0 means no bound.
	FileMaxRecords int `json:"file.maxRecords"`

	// Run on a bucket without versioning, soft delete or retention, or whose
	// protection cannot be read. A delete or overwrite of acknowledged objects
	// is then not recoverable. Logs a warning on every start.
	AllowUnprotectedBucket bool `json:"allowUnprotectedBucket"`
	// The pin of the bucket this pipeline wrote to, "<uuid>.<generation>",
	// printed by the first run with store.createPin. A recreated bucket and a
	// copy-based restore fail Open when it does not match.
	StoreExpectedPin string `json:"store.expectedPin"`
	// First run only: create the pin object <prefix>/_conduit/pin (never
	// overwritten) and log the value to put in store.expectedPin.
	StoreCreatePin bool `json:"store.createPin"`
	// Run without a pin. A bucket that was deleted and recreated, or restored,
	// is then written to as if nothing happened. Logs a warning on every start.
	StoreAllowUnpinned bool `json:"store.allowUnpinned"`
}

// PartitionerConfig returns the partitioner settings.
func (c *Config) PartitionerConfig() partitioner.Config {
	return partitioner.Config{
		Family:             Family,
		Kind:               c.Partitioner,
		Fields:             c.PartitionerFields,
		PathFormat:         c.PartitionerPathFormat,
		Duration:           c.PartitionerDuration,
		Timezone:           c.PartitionerTimezone,
		TimestampExtractor: c.PartitionerTimestampExtractor,
		TimestampField:     c.PartitionerTimestampField,
	}
}

// Encoder builds the encoder from the format settings.
func (c *Config) Encoder() (format.Encoder, error) {
	e, err := format.NewEncoder(c.Format, c.BytearraySeparator, c.BytearrayExtension, format.Compression(c.Compression))
	if err != nil {
		return format.Encoder{}, configErr(codeInvalidFormat, "%v", err)
	}
	e.Family = Family
	if c.ParquetLayout == string(format.LayoutTyped) && c.Format != format.Parquet {
		return format.Encoder{}, configErr(codeInvalidFormat, "format.parquet.layout: typed needs format parquet, got %s; set format: parquet or layout: opencdc", c.Format)
	}
	return e, nil
}

// Validate implements sdk.Validatable.
func (c *Config) Validate(ctx context.Context) error {
	if err := c.DefaultDestinationMiddleware.Validate(ctx); err != nil {
		return err
	}
	if _, err := partitioner.New(c.PartitionerConfig()); err != nil {
		return err
	}
	if _, err := c.Encoder(); err != nil {
		return err
	}
	if c.FileMaxBytes < 0 || c.FileMaxRecords < 0 {
		return configErr(codeInvalidFileLimit, "file.maxBytes and file.maxRecords must not be negative")
	}
	if c.FileMaxBytes > gocloudstore.DefaultMaxObjectBytes {
		return configErr(codeInvalidFileLimit, "file.maxBytes: %d is above the store's bound of %d; lower it", c.FileMaxBytes, gocloudstore.DefaultMaxObjectBytes)
	}
	if strings.HasPrefix(c.Prefix, "/") || strings.HasSuffix(c.Prefix, "/") {
		return configErr(codeInvalidPrefix, "prefix: must not start or end with a slash; for example conduit/out")
	}
	if c.StoreCreatePin && c.StoreExpectedPin != "" {
		return configErr(codePinSettings, "store.createPin and store.expectedPin are exclusive: createPin is for the first run only; remove it once store.expectedPin is set")
	}
	if err := validateEndpoint(c.Endpoint); err != nil {
		return err
	}
	return validateCredentials(c.CredentialsJSON)
}

func validateEndpoint(ep string) error {
	if ep == "" {
		return nil
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return configErr(codeInvalidEndpoint, "endpoint: must be an http or https URL, for example http://localhost:4443/storage/v1/")
	}
	if u.User != nil {
		return configErr(codeInvalidEndpoint, "endpoint: must not contain user info; put the service account key in credentialsJSON")
	}
	return nil
}

// validateCredentials accepts only a service account key. Everything else can
// name a local file, a URL or an executable as its credential source, or is a
// person's login, or the host's identity.
func validateCredentials(raw string) error {
	if raw == "" {
		return nil
	}
	var probe struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(raw), &probe); err != nil {
		return codes.NewConfig(Family, codes.AmbientCredentialsUnsupported, "credentialsJSON must be the content of a service account key (JSON), not a file path or anything else; it is not valid JSON")
	}
	if probe.Type != "service_account" {
		return codes.NewConfig(Family, codes.AmbientCredentialsUnsupported, "credentialsJSON has type %q; only service_account is accepted (external_account can run an executable or read a file, authorized_user is a person's login). Create a service account key", probe.Type)
	}
	return nil
}
