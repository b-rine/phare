package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testBatchID = "3f0f0a5e-2b31-4e6a-9a0f-9a0f3f0f0a5e"

func rejectedBatch(stream Stream, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/runs/1/"+stream.Name, strings.NewReader(body))
	r.SetPathValue("run_id", "1")
	w := httptest.NewRecorder()
	(&Server{}).ingest(w, r, stream)
	return w
}

func TestMalformedBatchID(t *testing.T) {
	w := rejectedBatch(Streams[0], `{"batch_id":"x`+testBatchID+`y","records":[]}`)
	if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), "batch_id must be a UUID") {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
}

func TestRecordTypeError(t *testing.T) {
	w := rejectedBatch(Streams[0], `{"batch_id":"`+testBatchID+`","records":[{"seq":0,"t":1,"x":1,"y":2,"z":3,"qw":1,"qx":"bad","qy":0,"qz":0}]}`)
	if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), "records[0]: qx") {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
}

func BenchmarkIngest(b *testing.B) {
	for _, tc := range []struct {
		stream  Stream
		variant string
		record  string
	}{
		{Streams[0], "", `{"seq":42,"t":1.23,"x":1,"y":2,"z":3,"qw":1,"qx":0,"qy":0,"qz":0},`},
		{Streams[1], "", `{"seq":42,"t":1.23,"ax":1,"ay":2,"az":3,"gx":0,"gy":0,"gz":0},`},
		{Streams[0], "/lower", `{"seq":42,"t":1e-6,"x":1,"y":2,"z":3,"qw":1,"qx":0,"qy":0,"qz":0},`},
		{Streams[0], "/upper", `{"seq":42,"t":1E-6,"x":1,"y":2,"z":3,"qw":1,"qx":0,"qy":0,"qz":0},`},
		{Streams[4], "", `{"seq":42,"t":1,"stage":"FFT","latency_us":1,"throughput_mbps":2},`},
		{Streams[3], "", `{"seq":42,"t":1,"object_id":"Car-1","ttc_seconds":2},`},
	} {
		for _, size := range []int{500, 50_000} {
			b.Run(fmt.Sprintf("%s/%d", tc.stream.Name+tc.variant, size), func(b *testing.B) {
				// The final empty record stops ingest before storage.
				body := `{"batch_id":"` + testBatchID + `","records":[` + strings.Repeat(tc.record, size) + `{}]}`
				want := fmt.Sprintf("records[%d]: seq is required", size)
				b.ReportAllocs()
				for b.Loop() {
					w := rejectedBatch(tc.stream, body)
					if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), want) {
						b.Fatalf("got %d %s", w.Code, w.Body)
					}
				}
			})
		}
	}
}

func BenchmarkIgnoredFields(b *testing.B) {
	var body strings.Builder
	body.WriteString(`{"platform":"p","source_type":"sim"`)
	for i := range 100_000 {
		fmt.Fprintf(&body, `,"Field%d":1`, i)
	}
	body.WriteByte('}')
	b.ReportAllocs()
	for b.Loop() {
		if err := readJSON(body.String(), &runCreateBody{}); err != nil {
			b.Fatal(err)
		}
	}
}
