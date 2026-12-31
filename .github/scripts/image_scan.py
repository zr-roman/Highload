"""Scan each released image once. Only a complete Trivy report can pass."""

import json
import os
import subprocess
import sys


def scan(image, trivy):
    report = subprocess.check_output([
        "docker", "run", "--rm", "-v", "trivy-cache:/root/.cache/trivy",
        trivy, "image", "--ignore-unfixed", "--severity", "HIGH,CRITICAL",
        "--quiet", "--no-progress", "--format", "json", image,
    ])
    results = json.loads(report)["Results"]
    if not isinstance(results, list) or not results:
        raise ValueError("missing scan targets")

    counts = {"HIGH": 0, "CRITICAL": 0}
    for target in results:
        name = target["Target"]
        # Keep the default secret checks without printing matched secret material.
        for kind in ("Vulnerabilities", "Secrets"):
            findings = target.get(kind, [])
            if not isinstance(findings, list):
                raise ValueError(f"invalid {kind} in {name}")
            for item in findings:
                severity = item["Severity"]
                counts[severity] += 1
                if kind == "Secrets":
                    print(name, severity, item["RuleID"])
                else:
                    print(name, severity, item["VulnerabilityID"], item["PkgName"],
                          item["InstalledVersion"], "->", item["FixedVersion"])
    return counts


def run(images, trivy, summary):
    if not images:
        print("::error::No released images found")
        return 1
    print("| Image | HIGH | CRITICAL |\n|---|---:|---:|", file=summary)
    failed = False
    for image in images:
        print(f"::group::{image}", flush=True)
        try:
            counts = scan(image, trivy)
        except (OSError, subprocess.CalledProcessError, ValueError, KeyError, TypeError) as error:
            print(f"::error::Trivy could not check {image}: {error}")
            print(f"| `{image}` | **not checked** | **not checked** |", file=summary)
            failed = True
        else:
            print(f"| `{image}` | {counts['HIGH']} | {counts['CRITICAL']} |", file=summary)
            if counts["CRITICAL"]:
                print(f"::error::{image} has critical findings")
                failed = True
        finally:
            print("::endgroup::", flush=True)
    return int(failed)


if __name__ == "__main__":
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
        sys.exit(run(sys.stdin.read().split(), os.environ["TRIVY_IMAGE"], summary))
