package testenv

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func Test_Require_Helper(t *testing.T) {
	if os.Getenv("WEBHOOK_TEST_REQUIRE_HELPER") != "1" {
		return
	}
	Require(t, "WEBHOOK_TEST_DATABASE_URL", "WEBHOOK_TEST_KAFKA_BROKER")
}

func Test_Missing_Dependencies_Fail_In_CI_And_Skip_Locally(t *testing.T) {
	var env []string
	for _, item := range os.Environ() {
		key, _, _ := strings.Cut(item, "=")
		if key != "CI" && key != "WEBHOOK_TEST_DATABASE_URL" && key != "WEBHOOK_TEST_KAFKA_BROKER" && key != "WEBHOOK_TEST_REQUIRE_HELPER" {
			env = append(env, item)
		}
	}
	for _, tc := range []struct {
		name string
		ci   bool
	}{{"local", false}, {"CI", true}} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^Test_Require_Helper$", "-test.v")
			cmd.Env = append(append([]string(nil), env...), "WEBHOOK_TEST_REQUIRE_HELPER=1")
			if tc.ci {
				cmd.Env = append(cmd.Env, "CI=true")
			}
			out, err := cmd.CombinedOutput()
			if tc.ci && (err == nil || !strings.Contains(string(out), "--- FAIL: Test_Require_Helper")) {
				t.Fatalf("CI unexpectedly passed: %s", out)
			}
			if !tc.ci && (err != nil || !strings.Contains(string(out), "--- SKIP: Test_Require_Helper")) {
				t.Fatalf("local run did not skip: %s %v", out, err)
			}
		})
	}
}
