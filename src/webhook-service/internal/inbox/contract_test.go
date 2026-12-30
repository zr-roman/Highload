package inbox

import (
	"os"
	"testing"
)

// The reference events are shared with the .NET tests: Payments.Api is checked to write them, the ledger and the
// history to read them. go test does not notice a change of a file outside the module: run it with -count=1.
func Test_Reference_Events_Become_Whole_Webhooks(t *testing.T) {
	for _, tc := range []struct{ status, topic, id, finalAt string }{
		{"captured", "payments.captured", "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42", "2026-12-30T10:15:31.123456Z"},
		{"declined", "payments.finalized", "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c43", "2026-12-30T10:15:30.500000Z"},
		{"voided", "payments.finalized", "0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c44", "2026-12-30T10:15:32.123456Z"},
	} {
		t.Run(tc.status, func(t *testing.T) {
			raw, err := os.ReadFile("../../../../tests/contracts/payment-" + tc.status + ".json")
			if err != nil {
				t.Fatal(err)
			}
			_, got, err := decode(tc.topic, raw)
			if err != nil {
				t.Fatal(err)
			}
			want := envelope{"evt_" + tc.id, "payment." + tc.status, tc.finalAt,
				data{tc.id, 42, 150000, "RUB", tc.status, "2026-12-30T10:15:29.987654Z"}}
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}
