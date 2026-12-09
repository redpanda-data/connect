// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command sink is an OTLP/HTTP trace endpoint that accepts every request and
// counts the spans in it. The trace export saturation harness runs it in a
// container as the pipeline's destination and reads the count from /count.
package main

import (
	"bytes"
	"compress/gzip"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync/atomic"
)

func main() {
	addr := flag.String("addr", "0.0.0.0:4318", "address to listen on")
	flag.Parse()

	var spans atomic.Int64
	http.HandleFunc("/count", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, spans.Load())
	})
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		var src io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			src = zr
		}
		body, err := io.ReadAll(src)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Counts "spanId" keys, so it needs JSON requests and spans without
		// links, which is what the harness sends. A parent is "parentSpanId",
		// which the quoted form does not match.
		spans.Add(int64(bytes.Count(body, []byte(`"spanId"`))))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	})
	log.Fatal(http.ListenAndServe(*addr, nil))
}
