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

package externalstate

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	mongoConn "github.com/conduitio-labs/conduit-connector-mongo"
	"github.com/conduitio-labs/conduit-connector-mongo/source"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/bson"
)

// The kill -9 test runs the source in a child process, kills it with SIGKILL at
// an arbitrary instant, resumes from the position of the last record the parent
// counts as acknowledged, and repeats. Whatever the child had read past that
// position is delivered again; nothing may be missing (invariants 2, 3 and 7).
//
// The child is this test binary run with the environment below.
const (
	childEnv      = "MONGO_KILL9_CHILD"
	childURI      = "MONGO_KILL9_URI"
	childDB       = "MONGO_KILL9_DB"
	childColl     = "MONGO_KILL9_COLL"
	childPosition = "MONGO_KILL9_POSITION"
	childOut      = "MONGO_KILL9_OUT"
)

// delivered is one line the child writes for every record it reads.
type delivered struct {
	ID       string `json:"id"`
	Position []byte `json:"position"`
}

// TestKill9Helper is the child. It does nothing unless the parent started it.
//
//nolint:paralleltest // runs as a child process, not as one of the parallel tests
func TestKill9Helper(t *testing.T) {
	if os.Getenv(childEnv) != "1" {
		t.Skip("runs only as a child of TestSource_Kill9_ResumesWithoutLoss")
	}

	ctx := t.Context()

	src := source.NewSource()
	cfg := map[string]string{
		"uri":                                os.Getenv(childURI),
		"db":                                 os.Getenv(childDB),
		"collection":                         os.Getenv(childColl),
		"batchSize":                          "50",
		"sdk.batch.size":                     "0",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}
	params := mongoConn.Connector.NewSpecification().SourceParams
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), params); err != nil {
		t.Fatalf("parse config: %v", err)
	}

	var pos opencdc.Position
	if enc := os.Getenv(childPosition); enc != "" {
		var err error
		if pos, err = base64.StdEncoding.DecodeString(enc); err != nil {
			t.Fatal(err)
		}
	}
	if err := src.Open(ctx, pos); err != nil {
		t.Fatalf("open: %v", err)
	}

	out, err := os.OpenFile( //nolint:gosec // a path the parent test gave this test binary
		os.Getenv(childOut), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}

	for {
		rec, err := src.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			time.Sleep(20 * time.Millisecond)

			continue
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}

		key, _ := rec.Key.(opencdc.StructuredData)
		line, err := json.Marshal(delivered{ID: fmt.Sprint(key["_id"]), Position: rec.Position})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := out.Write(append(line, '\n')); err != nil {
			t.Fatal(err)
		}
		// what the parent reads after the kill is what the child got to see
		if err := out.Sync(); err != nil {
			t.Fatal(err)
		}
	}
}

// startChild starts the child and returns it with the file it reports to.
func startChild(t *testing.T, coll string, pos opencdc.Position) (*exec.Cmd, string) {
	t.Helper()

	out := t.TempDir() + "/out-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	//nolint:gosec // re-executes this test binary
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestKill9Helper$", "-test.v")
	cmd.Env = append(os.Environ(),
		childEnv+"=1",
		childURI+"="+os.Getenv("CONNECTION_URI"),
		childDB+"="+dbName(t),
		childColl+"="+coll,
		childPosition+"="+base64.StdEncoding.EncodeToString(pos),
		childOut+"="+out,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}

	return cmd, out
}

func readDelivered(t *testing.T, path string) []delivered {
	t.Helper()

	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}

	var out []delivered
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var d delivered
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			// a line cut by the kill is a record the child never finished reporting
			continue
		}
		out = append(out, d)
	}

	return out
}

// modeOf returns the mode of a position: "snapshot" or "cdc".
func modeOf(pos opencdc.Position) string {
	var p struct {
		Mode string `json:"mode"`
	}
	_ = json.Unmarshal(pos, &p)

	return p.Mode
}

// waitForStreamLines waits until the child reported at least n records read from
// the change stream (positions in mode cdc).
func waitForStreamLines(t *testing.T, path string, n int, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		stream := 0
		for _, d := range readDelivered(t, path) {
			if modeOf(d.Position) == "cdc" {
				stream++
			}
		}
		if stream >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the child read fewer than %d stream records within %v", n, timeout)
}

// waitForLines waits until the child reported at least n records.
func waitForLines(t *testing.T, path string, n int, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(readDelivered(t, path)) >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the child reported fewer than %d records within %v", n, timeout)
}

func TestSource_Kill9_ResumesWithoutLoss(t *testing.T) {
	t.Parallel()

	client := connect(t)
	coll := newCollection(t, client)

	const snapshotDocs, streamRound, streamRounds = 1500, 120, 4
	docs := make([]any, 0, snapshotDocs)
	for i := range snapshotDocs {
		docs = append(docs, bson.M{"n": i})
	}
	if _, err := coll.InsertMany(t.Context(), docs); err != nil {
		t.Fatal(err)
	}

	want := snapshotDocs + streamRound*streamRounds
	seen := map[string]int{}
	var pos opencdc.Position
	const inFlight = 5 // records the child read that the parent does not count as acknowledged

	// Kills 0 and 1 land in the snapshot. Kills 2 to 5 land in the stream: before
	// each, documents are written while the source is down, so they can only reach
	// it through the resume token, and the parent waits until the child has read
	// stream records before it kills. From kill 3 on, the position the child
	// resumes from is a stream position whose token has advanced.
	for kill := range 2 + streamRounds {
		inStream := kill >= 2
		if inStream {
			more := make([]any, 0, streamRound)
			for i := range streamRound {
				more = append(more, bson.M{"n": snapshotDocs + (kill-2)*streamRound + i})
			}
			if _, err := coll.InsertMany(t.Context(), more); err != nil {
				t.Fatal(err)
			}
		}
		if kill >= 3 && modeOf(pos) != "cdc" {
			t.Fatalf("kill %d resumes from a %q position, want a stream position", kill, modeOf(pos))
		}

		cmd, out := startChild(t, coll.Name(), pos)
		if inStream {
			waitForStreamLines(t, out, 30+kill*5, 60*time.Second)
		} else {
			waitForLines(t, out, 40+kill*360, 60*time.Second)
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatalf("kill: %v", err)
		}
		_ = cmd.Wait()

		lines := readDelivered(t, out)
		if len(lines) <= inFlight {
			continue
		}
		acked := lines[:len(lines)-inFlight]
		for _, d := range acked {
			seen[d.ID]++
		}
		pos = acked[len(acked)-1].Position
		t.Logf("kill %d (%s): child read %d records, %d counted as acknowledged",
			kill, modeOf(lines[len(lines)-1].Position), len(lines), len(acked))
	}

	drainAndCheck(t, coll.Name(), pos, seen, want)
}

// drainAndCheck runs a last child that reads what is left, stops it once
// everything is in, and fails if any document was never delivered.
func drainAndCheck(t *testing.T, coll string, pos opencdc.Position, seen map[string]int, want int) {
	t.Helper()

	// a last child drains what is left; the parent stops it once everything is in
	cmd, out := startChild(t, coll, pos)
	deadline := time.Now().Add(90 * time.Second)
	final := map[string]bool{}
	for time.Now().Before(deadline) {
		for _, d := range readDelivered(t, out) {
			final[d.ID] = true
		}
		distinct := len(final)
		for id := range seen {
			if !final[id] {
				distinct++
			}
		}
		if distinct >= want {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()

	repeated := 0
	all := map[string]bool{}
	for id, n := range seen {
		all[id] = true
		repeated += n - 1
	}
	for id := range final {
		if all[id] {
			repeated++
		}
		all[id] = true
	}
	distinct := len(all)

	// Invariants 2 and 3: a restart never skips a record. Repeats are allowed
	// (at-least-once); losses are not.
	if distinct != want {
		t.Fatalf("lost records: %d of %d documents were never delivered (%d repeated)", want-distinct, want, repeated)
	}
	t.Logf("%d documents, every one delivered across 6 SIGKILLs and a final run; %d acknowledged records seen again",
		want, repeated)
}
