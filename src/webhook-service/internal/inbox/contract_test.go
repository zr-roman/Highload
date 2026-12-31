package inbox

import (
	"encoding/json"
	"errors"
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

// The forms of time that eventTime lets through, and the moments they mean. The .NET test of EventTimeConverter reads the
// same file, so the two patterns cannot part on any of these.
func Test_Allowed_Forms_Of_Time_Are_Read_As_The_Same_Moment(t *testing.T) {
	raw, err := os.ReadFile("../../../../tests/contracts/event-times.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Time string `json:"time"`
		UTC  string `json:"utc"`
	}
	if err = json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no times in the file")
	}
	for _, tc := range cases {
		t.Run(tc.Time, func(t *testing.T) {
			var got eventTime
			if err := json.Unmarshal([]byte(`"`+tc.Time+`"`), &got); err != nil {
				t.Fatal(err)
			}
			if utc := timestamp(got.Time); utc != tc.UTC {
				t.Fatalf("got %s, want %s", utc, tc.UTC)
			}
		})
	}
}

// The file says what every consumer does with each event; the ledger and the history check their part in .NET.
func Test_Invalid_Events_Are_Treated_As_The_Contract_Says(t *testing.T) {
	raw, err := os.ReadFile("../../../../tests/contracts/invalid-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name     string          `json:"name"`
		Topic    string          `json:"topic"`
		Webhooks string          `json:"webhooks"`
		Event    json.RawMessage `json:"event"`
	}
	if err = json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no invalid events in the file")
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			_, _, err := decode(tc.Topic, tc.Event)
			switch tc.Webhooks {
			case "accepts":
				if err != nil {
					t.Fatalf("rejected: %v", err)
				}
			case "rejects":
				if !errors.Is(err, ErrInvalidEvent) {
					t.Fatalf("expected a permanent event error, got %v", err)
				}
			default:
				t.Fatalf("unknown expectation %q", tc.Webhooks)
			}
		})
	}
}
