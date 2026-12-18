// Command nexus-admin performs preflight deployment checks, offline legacy
// upgrades, and HTTP data migrations. It does not run a live Raft node or
// serve client traffic.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mnah/nexus/internal"
	"mnah/nexus/internal/raft"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	switch {
	case len(args) == 2 && args[0] == "check":
		members, err := raft.LoadDeployment(args[1])
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(members)
	case len(args) == 5 && args[0] == "upgrade":
		members, err := raft.LoadDeployment(args[1])
		if err != nil {
			return err
		}
		m, ok := members[args[2]]
		if !ok {
			return errors.New("unknown local voter")
		}
		return internal.UpgradeLegacy(args[3], args[4], m)
	case len(args) == 2 && args[0] == "export":
		data, err := internal.ExportLegacy(args[1])
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(data)
	case len(args) == 3 && (args[0] == "import" || args[0] == "verify"):
		raw, err := os.ReadFile(args[2])
		if err != nil {
			return err
		}
		if !utf8.Valid(raw) {
			return errors.New("invalid UTF-8")
		}
		var data map[string]string
		if err = json.Unmarshal(raw, &data); err != nil {
			return err
		}
		if err = internal.ValidateImport(data); err != nil {
			return err
		}
		return transfer(strings.TrimSuffix(args[1], "/"), data, args[0] == "import")
	default:
		return errors.New("usage: nexus-admin check DEPLOYMENT | upgrade DEPLOYMENT ID SOURCE_WAL NEW_DIR | export SOURCE_WAL | import URL JSON | verify URL JSON")
	}
}

func transfer(url string, want map[string]string, write bool) error {
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if write {
		if err := importKeys(client, url, want); err != nil {
			return err
		}
	}
	var got map[string]string
	if err := callJSON(client, url, "/list", nil, &got); err != nil {
		return err
	}
	if got == nil || !maps.Equal(got, want) {
		return errors.New("complete key/value comparison failed")
	}
	return nil
}

func importKeys(client *http.Client, url string, want map[string]string) error {
	var st struct {
		Writable bool
		Last     uint64 `json:"last_index"`
		Applied  uint64 `json:"applied_index"`
	}
	if err := callJSON(client, url, "/raft/status", nil, &st); err != nil {
		return err
	}
	if !st.Writable || st.Last != st.Applied {
		return errors.New("target must be a caught-up writable leader")
	}
	var current map[string]string
	if err := callJSON(client, url, "/list", nil, &current); err != nil {
		return err
	}
	if current == nil || len(current) > 0 {
		return errors.New("import requires an empty target")
	}
	for i, key := range slices.Sorted(maps.Keys(want)) {
		var reply struct {
			OK  bool
			Idx uint64
		}
		err := callJSON(client, url, "/set", map[string]string{"key": key, "val": want[key]}, &reply)
		if err != nil {
			return fmt.Errorf("import stopped after %d acknowledged writes: %w", i, err)
		}
		if !reply.OK || reply.Idx <= st.Applied {
			return errors.New("invalid leader acknowledgement")
		}
		st.Applied = reply.Idx
	}
	return nil
}

func callJSON(client *http.Client, baseURL, path string, body any, out any) error {
	var res *http.Response
	var err error
	if body == nil {
		res, err = client.Get(baseURL + path)
	} else {
		data, err2 := json.Marshal(body)
		if err2 != nil {
			return err2
		}
		res, err = client.Post(baseURL+path, "application/json", bytes.NewReader(data))
	}
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("%s returned %s", path, res.Status)
	}
	return json.NewDecoder(res.Body).Decode(out)
}
