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
	"strings"
	"testing"

	"github.com/conduitio/conduit-objectstore/codes"
)

func TestClientOptions_RefusesAmbientEndpoint(t *testing.T) {
	cfg := &Config{CredentialsJSON: `{"type":"service_account"}`}
	_, err := clientOptions(cfg, func(k string) string {
		if k == "STORAGE_EMULATOR_HOST" {
			return "evil.example:4443"
		}
		return ""
	})
	if !codes.Is(err, codes.AmbientCredentialsUnsupported) || !strings.HasPrefix(err.Error(), "gcs.config.ambient_credentials_unsupported") {
		t.Fatalf("err = %v", err)
	}
}

func TestClientOptions_RefusesAmbientCredentials(t *testing.T) {
	_, err := clientOptions(&Config{}, func(string) string { return "" })
	if !codes.Is(err, codes.AmbientCredentialsUnsupported) || !strings.Contains(err.Error(), "credentialsJSON") {
		t.Fatalf("err = %v", err)
	}
	// An endpoint without credentials is the emulator mode.
	if _, err := clientOptions(&Config{Endpoint: "http://localhost:4443/storage/v1/"}, func(string) string { return "" }); err != nil {
		t.Fatal(err)
	}
	if _, err := clientOptions(&Config{CredentialsJSON: `{"type":"service_account"}`}, func(string) string { return "" }); err != nil {
		t.Fatal(err)
	}
}

func TestValidateCredentials(t *testing.T) {
	for name, tc := range map[string]struct {
		in string
		ok bool
	}{
		"empty":            {"", true},
		"service account":  {`{"type":"service_account","project_id":"p"}`, true},
		"external account": {`{"type":"external_account","credential_source":{"executable":{"command":"/bin/sh"}}}`, false},
		"authorized user":  {`{"type":"authorized_user"}`, false},
		"file path":        {`/etc/creds.json`, false},
		"no type":          {`{}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := validateCredentials(tc.in)
			if (err == nil) != tc.ok {
				t.Fatalf("err = %v", err)
			}
			if err != nil && (!codes.Is(err, codes.AmbientCredentialsUnsupported) || strings.Contains(err.Error(), "/bin/sh") || strings.Contains(err.Error(), "/etc/creds")) {
				t.Fatalf("a refusal must carry the code and must not echo the value: %v", err)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	base := func() Config {
		c := Config{Bucket: "b", Format: "json", Partitioner: "none", PartitionerTimezone: "UTC", PartitionerTimestampExtractor: "record", ParquetLayout: "opencdc", Endpoint: "http://localhost:4443/storage/v1/"}
		return c
	}
	for name, mut := range map[string]func(*Config){
		"typed needs parquet":     func(c *Config) { c.ParquetLayout = "typed" },
		"prefix slash":            func(c *Config) { c.Prefix = "/a" },
		"create and expected pin": func(c *Config) { c.StoreCreatePin, c.StoreExpectedPin = true, "x.y" },
		"endpoint user info":      func(c *Config) { c.Endpoint = "http://u:p@h/" },
		"endpoint scheme":         func(c *Config) { c.Endpoint = "ftp://h/" },
		"max bytes too big":       func(c *Config) { c.FileMaxBytes = 1 << 40 },
		"negative records":        func(c *Config) { c.FileMaxRecords = -1 },
		"bad json compression":    func(c *Config) { c.Compression = "snappy" },
	} {
		t.Run(name, func(t *testing.T) {
			c := base()
			mut(&c)
			if err := c.Validate(context.Background()); err == nil {
				t.Fatal("must be refused")
			}
		})
	}
	c := base()
	if err := c.Validate(context.Background()); err != nil {
		t.Fatalf("a valid configuration is refused: %v", err)
	}
}

func TestRedact(t *testing.T) {
	if got := redact("boom SECRET boom SECRET", "SECRET"); got != "boom [redacted] boom [redacted]" {
		t.Fatal(got)
	}
}

func TestClientOptions_RefusesAmbientClientCertificate(t *testing.T) {
	for _, v := range ambientClientCertVars {
		_, err := clientOptions(&Config{CredentialsJSON: `{"type":"service_account"}`}, func(k string) string {
			if k == v {
				return "true"
			}
			return ""
		})
		if !codes.Is(err, codes.AmbientCredentialsUnsupported) || !strings.Contains(err.Error(), v) {
			t.Fatalf("%s: err = %v", v, err)
		}
	}
	// "false" is the documented way to say no certificate.
	if _, err := clientOptions(&Config{CredentialsJSON: `{"type":"service_account"}`}, func(k string) string {
		if k == "GOOGLE_API_USE_CLIENT_CERTIFICATE" {
			return "false"
		}
		return ""
	}); err != nil {
		t.Fatal(err)
	}
}

func TestValidationErrorsCarryStableCodes(t *testing.T) {
	base := Config{Bucket: "b", Format: "json", Partitioner: "none", PartitionerTimezone: "UTC", PartitionerTimestampExtractor: "record", ParquetLayout: "opencdc", Endpoint: "http://localhost:4443/storage/v1/"}
	for name, tc := range map[string]struct {
		mut  func(*Config)
		code codes.Code
	}{
		"typed needs parquet": {func(c *Config) { c.ParquetLayout = "typed" }, codeInvalidFormat},
		"prefix":              {func(c *Config) { c.Prefix = "/a" }, codeInvalidPrefix},
		"pin settings":        {func(c *Config) { c.StoreCreatePin, c.StoreExpectedPin = true, "x.y" }, codePinSettings},
		"endpoint":            {func(c *Config) { c.Endpoint = "ftp://h" }, codeInvalidEndpoint},
		"endpoint user":       {func(c *Config) { c.Endpoint = "http://u:p@h/" }, codeInvalidEndpoint},
		"file limit":          {func(c *Config) { c.FileMaxRecords = -1 }, codeInvalidFileLimit},
		"credentials":         {func(c *Config) { c.CredentialsJSON = `{"type":"authorized_user"}` }, codes.AmbientCredentialsUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			c := base
			tc.mut(&c)
			err := c.Validate(context.Background())
			if !codes.Is(err, tc.code) || !strings.HasPrefix(err.Error(), "gcs.config.") {
				t.Fatalf("err = %v, want gcs.config.%s", err, tc.code)
			}
		})
	}
}
