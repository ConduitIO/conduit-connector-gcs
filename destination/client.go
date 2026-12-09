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
	"os"

	"cloud.google.com/go/storage"
	"github.com/conduitio/conduit-objectstore/codes"
	"google.golang.org/api/option"
)

// envEmulatorHost is read by the Google storage client on its own and replaces
// the endpoint: an ambient redirect of every request to wherever the process
// environment says.
const envEmulatorHost = "STORAGE_EMULATOR_HOST"

const codeClientError codes.Code = "client_error"

// ambientClientCertVars are read by the Google auth transport and make it
// present a client certificate (mTLS) taken from the host: ambient
// configuration, refused like the endpoint override.
var ambientClientCertVars = []string{"GOOGLE_API_USE_CLIENT_CERTIFICATE", "GOOGLE_API_CERTIFICATE_CONFIG", "CLOUDSDK_CONTEXT_AWARE_USE_CLIENT_CERTIFICATE"}

// clientOptions returns the options of the storage client, built from the
// configuration alone. getenv is os.Getenv outside tests.
//
// Invariant 6 (exposure): the client never falls back to Application Default
// Credentials, the metadata server or a credentials file, and never takes its
// endpoint from the environment.
func clientOptions(cfg *Config, getenv func(string) string) ([]option.ClientOption, error) {
	// guard: refuse-ambient-endpoint tests=^TestClientOptions_RefusesAmbientEndpoint$
	if getenv(envEmulatorHost) != "" {
		return nil, codes.NewConfig(Family, codes.AmbientCredentialsUnsupported,
			"%s is set in the environment and would redirect every request; unset it and use the endpoint setting", envEmulatorHost)
	}
	// guard: refuse-ambient-client-cert tests=^TestClientOptions_RefusesAmbientClientCertificate$
	if v := ambientClientCertVar(getenv); v != "" {
		return nil, codes.NewConfig(Family, codes.AmbientCredentialsUnsupported,
			"%s is set in the environment and would make the client present a certificate taken from the host (mTLS); unset it. The connector uses explicit configuration only", v)
	}
	// guard: refuse-ambient-credentials tests=^TestClientOptions_RefusesAmbientCredentials$
	if cfg.CredentialsJSON == "" && cfg.Endpoint == "" {
		return nil, codes.NewConfig(Family, codes.AmbientCredentialsUnsupported,
			"credentialsJSON is not set. The connector uses explicit credentials only: it does not use Application Default Credentials or the metadata server. Set credentialsJSON to a service account key")
	}
	var opts []option.ClientOption
	if cfg.Endpoint != "" {
		opts = append(opts, option.WithEndpoint(cfg.Endpoint))
	}
	if cfg.CredentialsJSON != "" {
		// The credential type is fixed to a service account: the library does
		// not accept an external_account or authorized_user configuration
		// here, whatever the JSON says.
		opts = append(opts, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(cfg.CredentialsJSON)))
	} else {
		opts = append(opts, option.WithoutAuthentication())
	}
	return opts, nil
}

// ambientClientCertVar returns the name of an environment variable that turns
// on a host-supplied client certificate, or "".
func ambientClientCertVar(getenv func(string) string) string {
	for _, v := range ambientClientCertVars {
		if val := getenv(v); val != "" && val != "false" {
			return v
		}
	}
	return ""
}

func newClient(ctx context.Context, cfg *Config) (*storage.Client, error) {
	opts, err := clientOptions(cfg, os.Getenv)
	if err != nil {
		return nil, err
	}
	c, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, codes.NewConfig(Family, codeClientError, "could not create the GCS client: %s", redact(err.Error(), cfg.CredentialsJSON))
	}
	return c, nil
}

// redact removes the credentials from an error text.
func redact(s, secret string) string {
	if secret == "" {
		return s
	}
	for i := 0; i+len(secret) <= len(s); {
		if s[i:i+len(secret)] == secret {
			s = s[:i] + "[redacted]" + s[i+len(secret):]
			i += len("[redacted]")
			continue
		}
		i++
	}
	return s
}
