"""Replay two DDBid Renovate heads with Digestwerk in a disposable local registry."""

import argparse
import json
import os
import re
import shutil
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from urllib.error import HTTPError

from delivery.audit import Inspector, smoke
from delivery.cluster import RolloutFailure
from delivery.publish import reconcile
from delivery.release import Release, candidate, validate_bases
from delivery.tools import Registry, run
from tests.registry_acceptance import REGISTRY, PodCluster, local_http
from tests.test_delivery import MemoryIssues


READY = "/actuator/health/readiness"
CHART = "pkg:maven/org.webjars.npm/chart.js@"
ROOT = Path(__file__).resolve().parents[1]


class DDBidPod(PodCluster):
    """Use real Podman pods and inspect the config ID behind the manifest."""

    def wait_ready(self, value):
        assert self.running() == {value}
        for _ in range(60):
            try:
                if self.read(READY)["status"] == "UP":
                    break
            except OSError:
                pass
            time.sleep(0.5)
        else:
            raise RolloutFailure(f"{value} did not become ready")

        if value == self.bad_probe:
            # Exercise an actual misconfigured probe. The parent path needs auth.
            try:
                self.read("/actuator/health")
            except HTTPError as exc:
                assert exc.code == 401
                raise RolloutFailure("GET /actuator/health returned 401") from exc
            raise AssertionError("Unexpected anonymous access to the parent health endpoint")

    def snapshot(self):
        manifest, = self.running()
        obj = json.loads(run("podman", "inspect", self.container))[0]
        with local_http("http://" + self.address + "/webjars/chart.js/dist/chart.umd.min.js",
                        timeout=5) as response:
            version = re.search(rb"Chart\.js v([0-9.]+)", response.read(2048)).group(1).decode()
        return {
            "manifest": manifest, "pod": self.pod,
            "imageID": "sha256:" + obj["Image"].removeprefix("sha256:"),
            "config": self.registry.config_digest(manifest),
            "readiness": self.read(READY), "chart": version,
        }


def prepare_sources(temp, base, patch):
    """Only combine the reviewed Dockerfile and POM changes in a temporary Git repository."""
    def git(*args):
        return run("git", *args, cwd=ROOT)

    base, patch = (git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
                   for ref in (base, patch))
    start = git("rev-parse", base + "^")
    assert git("rev-parse", patch + "^") == start, "Both PRs must share the same starting commit"
    for rev, path in [(base, "Dockerfile"), (patch, "pom.xml")]:
        assert git("diff", "--name-only", start, rev) == path
    old = git("show", start + ":Dockerfile")
    new = git("show", base + ":Dockerfile")
    digest_pattern = r"(?m)^(FROM \S+amazoncorretto:25@sha256:)[a-f0-9]{64}$"
    assert old != new and re.sub(digest_pattern, r"\1", old) == re.sub(digest_pattern, r"\1", new)
    pom = git("show", start + ":pom.xml")
    expected, count = re.subn(r"(<artifactId>chart\.js</artifactId>\s*<version>)4\.6\.1</version>",
                              r"\g<1>4.6.3</version>", pom)
    assert count == 1 and git("show", patch + ":pom.xml") == expected

    source = temp / "source"
    run("git", "init", "-b", "main", str(source))

    def local(*args):
        return run("git", *args, cwd=source)

    for k, v in [("user.email", "test@example.invalid"), ("user.name", "Local delivery test"),
                 ("core.autocrlf", "false"), ("commit.gpgsign", "false"), ("tag.gpgsign", "false")]:
        local("config", k, v)
    local("fetch", "--no-tags", str(ROOT), base, patch)
    local("checkout", "--detach", base)
    local("merge", "--no-ff", "-m", "Local integration of the Chart.js patch", patch)
    return source, (start, base, local("rev-parse", "HEAD")), patch


def exercise(temp, evidence, registry, cluster, source, revisions, patch):
    audit = Inspector(registry, evidence, CHART, [], print)
    incidents = MemoryIssues()
    key = temp / "test"
    config = str(temp / "signing.json")
    os.environ["COSIGN_PASSWORD"] = uuid.uuid4().hex
    run("cosign", "generate-key-pair", "--output-key-prefix", str(key))
    run("cosign", "signing-config", "create", "--out", config)
    shutil.copyfile(key.with_suffix(".pub"), evidence / "test.pub")
    builds, inventory = [], {}

    def stage(rev):
        run("git", "checkout", "--detach", rev, cwd=source)
        release = Release(source, ".", "ddbid", "main", "mbuechner/ddbid")
        assert release.sha == rev
        run("git", "tag", release.tag, rev, cwd=source)
        run("git", "checkout", "--detach", release.tag, cwd=source)
        validate_bases(source / "Dockerfile")

        def build(target):
            print("Building", release.tag, flush=True)
            labels = [arg for k, v in release.labels().items() for arg in ("--label", f"{k}={v}")]
            log = run("podman", "build", "--platform=linux/amd64", "--format=oci", "--layers",
                      *labels, "-t", target, str(source))
            (evidence / f"{rev}.build.log").write_text(log, encoding="utf-8")
            builds.append(rev)
            run("podman", "push", "--tls-verify=false", target)

        value, built = candidate(registry, rev, build)
        assert built
        registry.check_release(value, release)
        inventory[value] = audit.inventory(value)
        print("Candidate", value, flush=True)
        return value

    def approve(value):
        ref = registry.ref(value)
        run("podman", "pull", "--tls-verify=false", ref)
        smoke("podman", ref, 8080, READY, uid=54321)
        audit.sign(value, inventory[value],
                   signing=["--allow-http-registry", "--key", str(key) + ".key", "--signing-config", config],
                   verification=["--allow-http-registry", "--key", str(key) + ".pub", "--insecure-ignore-tlog"])

    def deliver(value):
        return reconcile(value, registry, cluster, audit, approve, lambda: True)

    def no_build(_):
        raise AssertionError("Unexpected rebuild")

    initial = stage(revisions[0])
    base = stage(revisions[1])
    assert base != initial and builds.count(revisions[1]) == 1
    assert not deliver(base)
    assert cluster.snapshot()["chart"] == "4.6.1"
    report = evidence / (base[7:] + ".trivy.json")
    first = json.loads(report.read_bytes())["CreatedAt"]
    shutil.copyfile(report, evidence / "first.trivy.json")
    audit.results.clear()
    assert candidate(registry, revisions[1], no_build) == (base, False)
    assert not deliver(base)
    second = json.loads(report.read_bytes())["CreatedAt"]
    assert first != second and len(builds) == 2

    # Replay the previous image against the current database, never bypass a real finding.
    held = []
    for attempt in range(3):
        assert candidate(registry, revisions[0], no_build) == (initial, False)
        audit.results.pop(initial, None)
        problems = deliver(initial)
        assert problems and audit.results[initial], "Previous image no longer triggers a real blocker"
        incidents.sync(problems, f"local/{attempt}")
        held.append(registry.lookup("rolling"))
    assert incidents.writes == ["POST"] and held == [base] * 3

    updated = stage(revisions[2])
    assert not deliver(updated)
    incidents.sync([], "local/healthy")
    assert incidents.issue["state"] == "closed"
    healthy = cluster.snapshot()
    assert healthy["manifest"] == updated and healthy["chart"] == "4.6.3"
    assert CHART + healthy["chart"] in [c.get("purl") for c in json.loads(inventory[updated].read_bytes())["components"]]

    # Reuse the scanned, signed base update with a deliberately incorrect probe.
    cluster.bad_probe = base
    failure = deliver(base)
    assert "401" in str(failure) and registry.lookup("rolling") == updated
    assert registry.lookup("withdrawn-" + base[7:]) == base
    restored = cluster.snapshot()
    assert restored["manifest"] == updated and restored["imageID"] == healthy["imageID"] == restored["config"]
    assert restored["pod"] != healthy["pod"] and restored["chart"] == healthy["chart"]
    attempts = list(cluster.attempts)
    assert deliver(base) and cluster.attempts == attempts and builds == list(revisions)
    trace = {"environment": "local Podman, ephemeral registry and Cosign key", "chart_pr_head": patch,
             "builds": builds, "initial": initial, "base": base, "patched": updated,
             "base_scans": [first, second], "rescan_builds": 0, "blocked_rolling": held,
             "trivy_blockers": len(audit.results[initial]), "in_memory_posts": incidents.writes.count("POST"),
             "healthy": healthy, "failed_probe": failure[0], "withdrawn": base, "restored": restored}
    (evidence / "run.json").write_text(json.dumps(trace, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(trace, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_pr")
    parser.add_argument("chart_pr")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")
    evidence = ROOT / "target" / "delivery-proof" / time.strftime("%Y%m%d-%H%M%S")
    evidence.mkdir(parents=True)
    print("Evidence:", evidence, flush=True)
    with tempfile.TemporaryDirectory() as work, ExitStack() as cleanup:
        temp = Path(work)
        source, revisions, patch = prepare_sources(temp, args.base_pr, args.chart_pr)
        cid = run("podman", "run", "-d", "-p", "127.0.0.1::5000", REGISTRY)
        cleanup.callback(run, "podman", "rm", "-f", "-v", cid)
        host = run("podman", "port", cid, "5000/tcp").splitlines()[0]
        assert host.startswith("127.0.0.1:")
        os.environ.update(REGCTL_CONFIG=str(temp / "regctl.json"), SYFT_REGISTRY_INSECURE_USE_HTTP="true",
                          TRIVY_INSECURE="true", NO_PROXY="127.0.0.1,localhost," + os.environ.get("NO_PROXY", ""))
        run("regctl", "registry", "set", host, "--tls", "disabled")
        registry = Registry(host + "/acceptance/ddbid")
        cluster = DDBidPod(registry)
        cleanup.callback(cluster.stop)
        exercise(temp, evidence, registry, cluster, source, revisions, patch)


if __name__ == "__main__":
    main()
