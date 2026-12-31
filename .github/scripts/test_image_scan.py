import io
import json
import subprocess
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import image_scan


def report(*severities):
    findings = [
        dict(Severity=severity, VulnerabilityID="CVE-example", PkgName="pkg",
             InstalledVersion="1", FixedVersion="2")
        for severity in severities
    ]
    return json.dumps({"Results": [{"Target": "os", "Vulnerabilities": findings}]})


class ImageScanTests(unittest.TestCase):
    def check_scan(self, reports, expected):
        images = [f"image:{i}" for i in range(len(reports))]
        summary = io.StringIO()
        with patch("image_scan.subprocess.check_output", side_effect=reports) as docker:
            with redirect_stdout(io.StringIO()) as log:
                self.assertEqual(image_scan.run(images, "trivy", summary), expected)
            self.assertNotIn("sensitive-match", log.getvalue())
            self.assertEqual([call.args[0][-1] for call in docker.call_args_list], images)
        return summary.getvalue()

    def test_trivy_uses_quiet_json_and_release_policy(self):
        with patch("image_scan.subprocess.check_output", return_value=report()) as docker:
            image_scan.scan("image:1", "trivy")
        docker.assert_called_once()
        command = docker.call_args.args[0]
        args = command[command.index("trivy") + 1:]
        self.assertEqual(args[0], "image")
        for flag in ("--quiet", "--no-progress", "--ignore-unfixed"):
            self.assertIn(flag, args)
        for flag, value in (("--format", "json"), ("--severity", "HIGH,CRITICAL")):
            self.assertEqual(args.count(flag), 1)
            self.assertEqual(args[args.index(flag) + 1], value)

    def test_high_only_passes(self):
        self.assertIn("| 1 | 0 |", self.check_scan([report("HIGH")], 0))

    def test_clean_target_without_findings(self):
        self.assertIn("| 0 | 0 |", self.check_scan([b'{"Results":[{"Target":"os"}]}'], 0))

    def test_critical_secret_fails_without_logging_match(self):
        secret = {"RuleID": "example", "Severity": "CRITICAL", "Match": "sensitive-match"}
        data = json.dumps({"Results": [{"Target": "file", "Secrets": [secret]}]})
        self.assertIn("| 0 | 1 |", self.check_scan([data], 1))

    def test_critical_fails_and_continues(self):
        summary = self.check_scan([report("HIGH", "CRITICAL"), report()], 1)
        self.assertIn("| 1 | 1 |", summary)
        self.assertIn("| `image:1` | 0 | 0 |", summary)

    def test_failed_or_incomplete_scan_cannot_pass(self):
        for error in (subprocess.CalledProcessError(1, "docker", output=report()),
                      b"{", b"{}", b'{"Results":[]}', b'{"Results":[{"Target":"os","Secrets":null}]}'):
            with self.subTest(error=error):
                summary = self.check_scan([error, report()], 1)
                self.assertIn("| `image:0` | **not checked**", summary)
                self.assertIn("| `image:1` | 0 | 0 |", summary)

    def test_empty_image_list_fails(self):
        self.check_scan([], 1)
