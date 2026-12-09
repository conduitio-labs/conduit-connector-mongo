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

package destination

import (
	"testing"

	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

func TestWithMajorityWriteConcern(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		uri  string
		want *writeconcern.WriteConcern
	}{
		{"none chosen: majority", "mongodb://localhost:27017", writeconcern.Majority()},
		{"w=1 chosen: kept", "mongodb://localhost:27017/?w=1", writeconcern.W1()},
		{"w=majority chosen: kept", "mongodb://localhost:27017/?w=majority", writeconcern.Majority()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := withMajorityWriteConcern(options.Client().ApplyURI(tt.uri)).WriteConcern
			if got == nil || got.W != tt.want.W {
				t.Fatalf("want w=%v, got %+v", tt.want.W, got)
			}
		})
	}
}
