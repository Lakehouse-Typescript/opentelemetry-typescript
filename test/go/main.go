// Round-trip TypeScript payloads through the Go Collector's data model.
package main

import (
	"fmt"
	"os"
	"path/filepath"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

type request interface {
	UnmarshalProto([]byte) error
	MarshalJSON() ([]byte, error)
	UnmarshalJSON([]byte) error
	MarshalProto() ([]byte, error)
}

func newRequest(name string) request {
	switch name {
	case "trace":
		return ptraceotlp.NewExportRequest()
	case "metrics":
		return pmetricotlp.NewExportRequest()
	default:
		return plogotlp.NewExportRequest()
	}
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	for _, name := range []string{"trace", "metrics", "logs", "events"} {
		base := filepath.Join(os.Args[1], name)
		binary := newRequest(name)
		p, err := os.ReadFile(base + ".pb")
		check(err)
		check(binary.UnmarshalProto(p))
		j, err := binary.MarshalJSON()
		check(err)
		check(os.WriteFile(base+".go.json", j, 0600))

		text := newRequest(name)
		j, err = os.ReadFile(base + ".json")
		check(err)
		check(text.UnmarshalJSON(j))
		p, err = text.MarshalProto()
		check(err)
		check(os.WriteFile(base+".go.pb", p, 0600))
		fmt.Println(name, len(p), "protobuf bytes,", len(j), "JSON bytes")
	}
}
