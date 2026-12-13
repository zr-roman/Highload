package signature

import (
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"
)

type golden struct {
	Secret        string `json:"secret"`
	WebhookID     string `json:"webhookId"`
	Timestamp     string `json:"timestamp"`
	Body          string `json:"body"`
	SignedContent string `json:"signedContent"`
	Signature     string `json:"signature"`
}

func loadGolden(t *testing.T) (golden, time.Time) {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/signature-golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	ts, err := strconv.ParseInt(g.Timestamp, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return g, time.Unix(ts, 0)
}

func Test_Signature_Matches_The_Golden_File(t *testing.T) {
	g, at := loadGolden(t)
	if g.SignedContent != g.WebhookID+"."+g.Timestamp+"."+g.Body {
		t.Fatal("golden file is inconsistent: signedContent is not id.timestamp.body")
	}
	ts, _ := strconv.ParseInt(g.Timestamp, 10, 64)
	if got := Sign(g.Secret, g.WebhookID, ts, []byte(g.Body)); got != g.Signature {
		t.Fatalf("Sign = %q, golden file says %q", got, g.Signature)
	}
	if err := Verify(g.Secret, g.WebhookID, g.Timestamp, g.Signature, []byte(g.Body), at); err != nil {
		t.Fatalf("Verify rejected the golden request: %v", err)
	}
}

func Test_Changed_Body_Id_Or_Secret_Is_Rejected(t *testing.T) {
	g, at := loadGolden(t)
	cases := map[string]struct{ secret, id, body string }{
		"body":   {g.Secret, g.WebhookID, g.Body + " "},
		"id":     {g.Secret, g.WebhookID + "x", g.Body},
		"secret": {g.Secret + "x", g.WebhookID, g.Body},
	}
	for name, c := range cases {
		if err := Verify(c.secret, c.id, g.Timestamp, g.Signature, []byte(c.body), at); err != ErrNoValidSignature {
			t.Errorf("%s changed: got %v, want ErrNoValidSignature", name, err)
		}
	}
}

func Test_Timestamp_Window_Is_Five_Minutes_In_Both_Directions(t *testing.T) {
	g, at := loadGolden(t)
	check := func(now time.Time) error {
		return Verify(g.Secret, g.WebhookID, g.Timestamp, g.Signature, []byte(g.Body), now)
	}
	if err := check(at.Add(Tolerance)); err != nil {
		t.Errorf("exactly at the edge, late: %v", err)
	}
	if err := check(at.Add(-Tolerance)); err != nil {
		t.Errorf("exactly at the edge, early: %v", err)
	}
	if err := check(at.Add(Tolerance + time.Second)); err != ErrTimestampOutside {
		t.Errorf("old request: got %v, want ErrTimestampOutside", err)
	}
	if err := check(at.Add(-Tolerance - time.Second)); err != ErrTimestampOutside {
		t.Errorf("request from the future: got %v, want ErrTimestampOutside", err)
	}
}

func Test_Bad_Timestamp_Header_Is_Rejected(t *testing.T) {
	g, at := loadGolden(t)
	for _, h := range []string{"", "abc", "1.5"} {
		if err := Verify(g.Secret, g.WebhookID, h, g.Signature, []byte(g.Body), at); err != ErrBadTimestamp {
			t.Errorf("timestamp %q: got %v, want ErrBadTimestamp", h, err)
		}
	}
	// "0123..." parses as the same number but is a different text, so the signature must not match.
	if err := Verify(g.Secret, g.WebhookID, "0"+g.Timestamp, g.Signature, []byte(g.Body), at); err != ErrNoValidSignature {
		t.Errorf("zero-padded timestamp: got %v, want ErrNoValidSignature", err)
	}
}

func Test_One_Matching_Signature_Among_Several_Is_Enough(t *testing.T) {
	g, at := loadGolden(t)
	header := "v1,AAAA v2,whatever garbage " + g.Signature
	if err := Verify(g.Secret, g.WebhookID, g.Timestamp, header, []byte(g.Body), at); err != nil {
		t.Fatalf("got %v", err)
	}
	for _, h := range []string{"", "v2," + g.Signature[3:], g.Signature[3:], "v1,not base64!"} {
		if err := Verify(g.Secret, g.WebhookID, g.Timestamp, h, []byte(g.Body), at); err != ErrNoValidSignature {
			t.Errorf("header %q: got %v, want ErrNoValidSignature", h, err)
		}
	}
}
