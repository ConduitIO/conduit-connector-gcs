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

// Package destination is the GCS destination: configuration, credentials,
// the Open-time store checks and the write path.
//
// Invariants (docs/design-documents/20261203-gcs-azure-parquet-object-storage.md):
//
//   - 1: Write returns n only for records whose object GCS confirmed; the
//     count is the core's stored-count rule (conduit-objectstore/writer).
//   - 3: at-least-once. A crash between a confirmed object and its ack
//     redelivers the batch under new keys: a duplicate, never a loss.
//   - 6: records are stored as they are or refused with a coded error.
//   - 7: a SIGKILL at any instant is recoverable (tests/chaos).
//
// The connector keeps no state (invariants 2 and 5 do not apply): the store is
// shown safe at Open by the store pin and the protection checks.
package destination
