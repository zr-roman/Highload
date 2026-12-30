"""Exercise CI filters and image diffs, including Markdown-only and mixed changes."""

import importlib.util
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


detect = load_module("detect_changes", ROOT / ".github/scripts/detect-changes.py")
release = load_module("ci_release", ROOT / "deploy/ci-release.py")


class ChangeDetectionTests(unittest.TestCase):
    def test_markdown_only_is_not_backend_or_frontend(self):
        paths = {"src/antifraud-service/README.md", "frontend/docs/Guide.MD", "tests/README.Md"}
        self.assertFalse(detect.matches(paths, detect.BACKEND_PREFIXES, detect.BACKEND_FILES))
        self.assertFalse(detect.matches(paths, detect.FRONTEND_PREFIXES, detect.FRONTEND_FILES))

    def test_mixed_changes_still_run_appropriate_checks(self):
        cases = [
            ({"src/antifraud-service/README.md", "src/antifraud-service/antifraud/main.py"}, True, False),
            ({"frontend/README.md", "frontend/src/App.tsx"}, False, True),
            ({"frontend/src/App.tsx", "src/Payments.Api/Program.cs"}, True, True),
            ({".github/scripts/test_ci_filters.py"}, True, True),
        ]
        for paths, backend, frontend in cases:
            with self.subTest(paths=paths):
                self.assertEqual(detect.matches(paths, detect.BACKEND_PREFIXES, detect.BACKEND_FILES), backend)
                self.assertEqual(detect.matches(paths, detect.FRONTEND_PREFIXES, detect.FRONTEND_FILES), frontend)

    def test_manual_and_failed_comparison_remain_conservative(self):
        self.assertTrue(detect.matches(None, detect.BACKEND_PREFIXES, detect.BACKEND_FILES))
        self.assertTrue(detect.matches(None, detect.FRONTEND_PREFIXES, detect.FRONTEND_FILES))

    def test_smoke_script_alone_runs_backend_and_matches_push_filter(self):
        paths = {"deploy/smoke.ps1"}
        self.assertTrue(detect.matches(paths, detect.BACKEND_PREFIXES, detect.BACKEND_FILES))
        self.assertFalse(detect.matches(paths, detect.FRONTEND_PREFIXES, detect.FRONTEND_FILES))
        workflow = (ROOT / ".github/workflows/backend-ci.yml").read_text(encoding="utf-8")
        push_section = workflow.split("  push:", 1)[1].split("  pull_request:", 1)[0]
        self.assertIn('      - "deploy/smoke.ps1"', push_section.split("    paths:", 1)[1])

    def test_files_with_a_kafka_version_run_backend_and_match_push_filter(self):
        workflow = (ROOT / ".github/workflows/backend-ci.yml").read_text(encoding="utf-8")
        push_section = workflow.split("  push:", 1)[1].split("  pull_request:", 1)[0]
        for path in ("docker-compose.yml", "deploy/k8s/kafka.yaml", "frontend/e2e/compose.yaml"):
            with self.subTest(path=path):
                self.assertTrue(detect.matches({path}, detect.BACKEND_PREFIXES, detect.BACKEND_FILES))
                self.assertIn(f'      - "{path}"', push_section.split("    paths:", 1)[1])


class ImageReleaseTests(unittest.TestCase):
    def test_sink_initial_release_plans_its_dockerfile_and_updates_tag(self):
        with tempfile.TemporaryDirectory() as folder:
            kustomization = Path(folder) / "kustomization.yaml"
            output = Path(folder) / "output"
            kustomization.write_text("images:\n  - name: webhook-sink\n    newTag: dev\n", encoding="utf-8")
            with (
                patch.object(release, "KUSTOMIZATION", str(kustomization)),
                patch.object(release, "built_from", return_value=None),
                patch.dict(os.environ, {"GITHUB_OUTPUT": str(output)}),
            ):
                release.plan(set(release.CATALOG) - {"webhook-sink"})
                lines = output.read_text(encoding="utf-8").splitlines()
                matrix = json.loads(lines[0].removeprefix("matrix="))
                self.assertEqual(matrix["include"], [{
                    "service": "webhook-sink", "dockerfile": "src/webhook-service/cmd/webhook-sink/Dockerfile"
                }])
                self.assertEqual(lines[1], "services=webhook-sink")
                release.apply("abcdef123456", ["webhook-sink"])
                result = kustomization.read_text(encoding="utf-8")
                self.assertIn("newTag: abcdef123456\n    newName: ghcr.io/zr-roman/webhook-sink", result)

    def test_webhook_initial_release_plans_image_and_updates_only_its_tag(self):
        with tempfile.TemporaryDirectory() as folder:
            kustomization = Path(folder) / "kustomization.yaml"
            output = Path(folder) / "output"
            kustomization.write_text(
                "images:\n  - name: webhook-service\n    newTag: dev\n  - name: antifraud\n    newTag: old\n",
                encoding="utf-8",
            )
            with (
                patch.object(release, "KUSTOMIZATION", str(kustomization)),
                patch.object(release, "built_from", return_value=None),
                patch.dict(os.environ, {"GITHUB_OUTPUT": str(output)}),
            ):
                release.plan(set(release.CATALOG) - {"webhook-service"})
                lines = output.read_text(encoding="utf-8").splitlines()
                matrix = json.loads(lines[0].removeprefix("matrix="))
                self.assertEqual(matrix["include"], [{
                    "service": "webhook-service", "dockerfile": "src/webhook-service/Dockerfile"
                }])
                self.assertEqual(lines[1], "services=webhook-service")
                release.apply("abcdef123456", ["webhook-service"])
                result = kustomization.read_text(encoding="utf-8")
                self.assertIn("newTag: abcdef123456\n    newName: ghcr.io/zr-roman/webhook-service", result)
                self.assertIn("- name: antifraud\n    newTag: old", result)

    def test_real_git_diff_excludes_markdown_and_detects_source_removal(self):
        with tempfile.TemporaryDirectory() as folder:
            def git(*args):
                return subprocess.run(
                    ["git", *args], cwd=folder, check=True, capture_output=True, text=True
                ).stdout.strip()

            git("init", "-q")
            git("config", "user.name", "CI test")
            git("config", "user.email", "ci-test@example.invalid")
            project = Path(folder) / "src" / "antifraud-service"
            project.mkdir(parents=True)
            (project / "main.py").write_text("print(1)\n", encoding="utf-8")
            (project / "README.md").write_text("old\n", encoding="utf-8")
            git("add", ".")
            git("commit", "-qm", "initial")
            initial = git("rev-parse", "HEAD")
            (project / "README.md").write_text("new\n", encoding="utf-8")
            (project / "HELP.MD").write_text("documentation\n", encoding="utf-8")
            git("add", ".")
            git("commit", "-qm", "documentation")
            original = os.getcwd()
            try:
                os.chdir(folder)
                self.assertFalse(release.sources_changed(initial, ["src/antifraud-service"]))
                (project / "main.py").rename(project / "main.md")
                git("add", "-A")
                git("commit", "-qm", "rename source")
                self.assertTrue(release.sources_changed(initial, ["src/antifraud-service"]))
                event = Path(folder) / "event.json"
                event.write_text(json.dumps({"before": initial, "after": git("rev-parse", "HEAD")}), encoding="utf-8")
                with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "push", "GITHUB_EVENT_PATH": str(event)}):
                    paths = detect.changed_paths()
                self.assertIn("src/antifraud-service/main.py", paths)
                self.assertTrue(detect.matches(paths, detect.BACKEND_PREFIXES, detect.BACKEND_FILES))
            finally:
                os.chdir(original)

    def test_git_error_does_not_suppress_release(self):
        with patch.object(release.subprocess, "run") as run:
            run.return_value.returncode = 128
            self.assertTrue(release.sources_changed("invalid", ["frontend"]))


if __name__ == "__main__":
    unittest.main()
