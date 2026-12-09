// Copyright © 2026 Meroxa, Inc. & Yalantis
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

package iterator

import (
	"errors"
	"testing"
)

func TestPollingFallback(t *testing.T) {
	t.Parallel()

	cosmos := errors.New("(Location40324) " + matchProjectStageErrMessage)
	other := errors.New("connection refused")

	t.Run("cosmosdb, not opted in: refused with a code", func(t *testing.T) {
		t.Parallel()

		var coded *CodedError
		if err := pollingFallback(cosmos, false); !errors.As(err, &coded) || coded.Code != CodeChangeStreamUnsupported {
			t.Fatalf("want code %q, got %v", CodeChangeStreamUnsupported, err)
		}
	})

	t.Run("cosmosdb, opted in: polling", func(t *testing.T) {
		t.Parallel()

		if err := pollingFallback(cosmos, true); err != nil {
			t.Fatalf("want the fallback, got %v", err)
		}
	})

	t.Run("any other error is never a reason to poll", func(t *testing.T) {
		t.Parallel()

		for _, allow := range []bool{false, true} {
			err := pollingFallback(other, allow)
			if err == nil || !errors.Is(err, other) {
				t.Fatalf("allow=%v: want the error back, got %v", allow, err)
			}
		}
	})
}
