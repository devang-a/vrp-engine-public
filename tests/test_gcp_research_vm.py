"""Tests for scripts/gcp-research-vm.sh safety guardrails, quoting, and lifecycle."""
from __future__ import annotations

import base64
import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "gcp-research-vm.sh"


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _make_fake_repo(tmp: Path, *, mode: str = "paper_only", live: object = False) -> Path:
    repo = tmp / "repo"
    (repo / "config").mkdir(parents=True)
    (repo / "src").mkdir()
    (repo / "rust").mkdir()
    (repo / "data" / "research").mkdir(parents=True)
    (repo / "config" / "policy.json").write_text(
        json.dumps({"mode": mode, "live_execution_enabled": live}),
        encoding="utf-8",
    )
    return repo


def _make_fake_cli_bin(
    tmp: Path,
    state_file: Path,
    log_file: Path,
    *,
    remote_exit: int = 0,
    bootstrap_state: str = "READY",
    delete_fail_mode: str = "ok",
    create_fail_mode: str = "ok",
    sleep_in_remote: float = 0.0,
) -> Path:
    bin_dir = tmp / "bin"
    bin_dir.mkdir(exist_ok=True)

    _write_exec(
        bin_dir / "gcloud",
        f"""#!{sys.executable}
import json, pathlib, sys
state_p = pathlib.Path({str(state_file)!r})
log_p = pathlib.Path({str(log_file)!r})
args = sys.argv[1:]
with log_p.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"bin": "gcloud", "args": args}}) + "\\n")

state = json.loads(state_p.read_text(encoding="utf-8")) if state_p.exists() else {{"exists": False}}
if args[:3] == ["compute", "instances", "describe"]:
    if state.get("describe_network_error"):
        sys.stderr.write("ERROR: (gcloud.compute.instances.describe) HTTPError 503: Service Unavailable\\n")
        sys.exit(1)
    if not state.get("exists"):
        sys.stderr.write("ERROR: (gcloud.compute.instances.describe) Could not fetch resource: The resource was not found\\n")
        sys.exit(1)
    fmt = next((a.split("=", 1)[1] for a in args if a.startswith("--format=")), "")
    if fmt == "json":
        print(json.dumps({{
            "name": args[3],
            "status": state.get("status", "RUNNING"),
            "labels": state.get("labels", {{"managed-by": "gcp-research-vm"}}),
            "networkInterfaces": [{{"accessConfigs": [{{"natIP": state.get("ip", "34.93.0.99")}}]}}],
        }}))
    elif "natIP" in fmt:
        print(state.get("ip", "34.93.0.99"))
    elif fmt == "value(status)":
        print(state.get("status", "RUNNING"))
    else:
        print(f"{{args[3]}} RUNNING")
    sys.exit(0)
if args[:3] == ["compute", "instances", "create"]:
    if {create_fail_mode!r} == "already_exists":
        sys.stderr.write("ERROR: (gcloud.compute.instances.create) The resource already exists (alreadyExists)\\n")
        sys.exit(1)
    # Inspect startup script from --metadata-from-file and verify bash -n!
    for a in args:
        if a.startswith("--metadata-from-file="):
            val = a.split("=", 1)[1]
            delim = ","
            if val.startswith("^") and len(val) > 2 and val[2] == "^":
                delim = val[1]
                val = val[3:]
            for pair in val.split(delim):
                k, p = pair.split("=", 1)
                if k == "startup-script":
                    state["startup_script"] = pathlib.Path(p).read_text(encoding="utf-8")
                elif k == "ssh-keys":
                    state["ssh_keys"] = pathlib.Path(p).read_text(encoding="utf-8")
    state["exists"] = True
    state["status"] = "RUNNING"
    state["labels"] = {{"managed-by": "gcp-research-vm"}}
    state["create_args"] = args
    state_p.write_text(json.dumps(state), encoding="utf-8")
    sys.exit(0)
if args[:3] == ["compute", "instances", "delete"]:
    if {delete_fail_mode!r} == "network_error":
        sys.stderr.write("ERROR: (gcloud.compute.instances.delete) Connection timed out\\n")
        sys.exit(1)
    if not state.get("exists"):
        sys.stderr.write("ERROR: (gcloud.compute.instances.delete) The resource was not found\\n")
        sys.exit(1)
    state["exists"] = False
    state["deleted"] = True
    state_p.write_text(json.dumps(state), encoding="utf-8")
    sys.exit(0)
sys.exit(0)
""",
    )

    # Realistic OpenSSH simulator: separates ssh options, target, and remote command tokens,
    # joins remote tokens with spaces (just like OpenSSH), and parses bash -s -- '<b64>'.
    _write_exec(
        bin_dir / "ssh",
        f"""#!{sys.executable}
import base64, json, pathlib, shlex, subprocess, sys, time
log_p = pathlib.Path({str(log_file)!r})
args = sys.argv[1:]
stdin_data = sys.stdin.read() if not sys.stdin.isatty() else ""
# Parse options to locate target and remote command tokens.
i = 0
while i < len(args):
    if args[i] in ("-i", "-o", "-p"):
        i += 2
    elif args[i].startswith("-"):
        i += 1
    else:
        break
target = args[i] if i < len(args) else ""
remote_tokens = args[i + 1:]
remote_cmdline = " ".join(remote_tokens)

entry = {{"bin": "ssh", "target": target, "remote_cmdline": remote_cmdline, "args": args}}
with log_p.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(entry) + "\\n")

if remote_cmdline == "true":
    sys.exit(0)
if "daytrader-research-ready" in remote_cmdline:
    print({bootstrap_state!r})
    sys.exit(0)
if "tail -n 40" in remote_cmdline:
    print("simulated bootstrap error log")
    sys.exit(0)
if remote_cmdline.startswith("bash -s -- ") and "base64 -d" in stdin_data:
    # Simulate OpenSSH passing remote_cmdline through /bin/sh -c!
    tokens = shlex.split(remote_cmdline)
    assert tokens[:3] == ["bash", "-s", "--"], f"bad remote cmdline: {{remote_cmdline!r}}"
    assert len(tokens) == 4, f"remote command word-split bug: {{tokens!r}}"
    decoded = base64.b64decode(tokens[3]).decode("utf-8")
    with log_p.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({{"bin": "ssh_decoded_cmd", "cmd": decoded}}) + "\\n")
    if {sleep_in_remote} > 0:
        time.sleep({sleep_in_remote})
    sys.exit({remote_exit})
sys.exit(0)
""",
    )

    _write_exec(
        bin_dir / "rsync",
        f"""#!{sys.executable}
import json, pathlib, sys
log_p = pathlib.Path({str(log_file)!r})
args = sys.argv[1:]
with log_p.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"bin": "rsync", "args": args}}) + "\\n")
sys.exit(0)
""",
    )
    return bin_dir


class TestGcpResearchVm(unittest.TestCase):
    def test_bash_syntax_and_help_complete(self) -> None:
        proc = subprocess.run(["bash", "-n", str(SCRIPT)], capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        h = subprocess.run(["bash", str(SCRIPT), "--help"], capture_output=True, text=True)
        self.assertEqual(h.returncode, 0)
        self.assertIn("--dry-run", h.stdout)

    def test_dry_run_defaults_and_guardrails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = _make_fake_repo(Path(td))
            env = {**os.environ, "DAYTRADER_REPO_ROOT": str(repo)}
            proc = subprocess.run(
                [
                    "bash",
                    str(SCRIPT),
                    "run",
                    "--dry-run",
                    "--pull-dir",
                    "data/research/strat-v2/",
                    "--gcs-out",
                    "strat-v2-20261206",
                    "--",
                    "cargo test && echo ok",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            cfg = json.loads(proc.stdout)
            self.assertEqual(cfg["instance"], "daytrader-research")
            self.assertEqual(cfg["machine_type"], "c2d-highcpu-16")
            self.assertEqual(cfg["max_run_duration"], "4h")
            self.assertEqual(cfg["instance_termination_action"], "DELETE")
            self.assertTrue(cfg["boot_disk_auto_delete"])
            self.assertEqual(cfg["pull_dir"], "data/research/strat-v2")
            self.assertEqual(cfg["gcs_out"], "strat-v2-20261206")
            self.assertEqual(cfg["remote_cmd"], "cargo test && echo ok")

    def test_rejects_protected_production_instance_names(self) -> None:
        for bad in ("daytrader-recorder", "my-recorder-2", "prod-vm", "daytrader-prod"):
            with self.subTest(bad=bad):
                proc = subprocess.run(
                    ["bash", str(SCRIPT), "status", "--name", bad, "--dry-run"],
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("protected instance name", proc.stderr)

    def test_rejects_malicious_env_identifiers(self) -> None:
        bad_envs = [
            {"CLOUD_RESEARCH_USER": 'dev"; id; #'},
            {"DAYTRADER_GCP_PROJECT": "bad;rm -rf /"},
            {"DAYTRADER_GCP_ZONE": "asia-south1-a;id"},
            {"DAYTRADER_GCS_BUCKET": "http://not-gcs"},
            {"DAYTRADER_GCS_BUCKET": "gs://bucket;rm"},
        ]
        for extra in bad_envs:
            with self.subTest(extra=extra):
                proc = subprocess.run(
                    ["bash", str(SCRIPT), "status", "--dry-run"],
                    env={**os.environ, **extra},
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)

    def test_rejects_live_missing_symlink_or_non_dict_policy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cases = [
                ("live_bool", _make_fake_repo(base / "live", mode="paper_only", live=True)),
                ("live_mode", _make_fake_repo(base / "mode", mode="live", live=False)),
            ]
            # Missing policy
            repo_missing = base / "missing"
            (repo_missing / "config").mkdir(parents=True)
            cases.append(("missing", repo_missing))
            # Symlinked policy
            repo_sym = base / "sym"
            (repo_sym / "config").mkdir(parents=True)
            real_pol = base / "real_policy.json"
            real_pol.write_text(json.dumps({"mode": "paper_only", "live_execution_enabled": False}))
            (repo_sym / "config" / "policy.json").symlink_to(real_pol)
            cases.append(("symlink", repo_sym))
            # Non-dict JSON policy
            repo_list = base / "list"
            (repo_list / "config").mkdir(parents=True)
            (repo_list / "config" / "policy.json").write_text("[]", encoding="utf-8")
            cases.append(("non_dict", repo_list))

            for label, repo in cases:
                with self.subTest(label=label):
                    proc = subprocess.run(
                        ["bash", str(SCRIPT), "up", "--dry-run"],
                        env={**os.environ, "DAYTRADER_REPO_ROOT": str(repo)},
                        capture_output=True,
                        text=True,
                    )
                    self.assertNotEqual(proc.returncode, 0)

    def test_rejects_cost_bounds_pull_dir_bypasses_and_orphan_gcs_out(self) -> None:
        cases = [
            (["up", "--max-hours", "0", "--dry-run"], "--max-hours"),
            (["up", "--max-hours", "9", "--dry-run"], "--max-hours"),
            (["up", "--disk-gb", "20", "--dry-run"], "--disk-gb"),
            (["up", "--disk-gb", "500", "--dry-run"], "--disk-gb"),
            (["up", "--machine-type", "bad;rm", "--dry-run"], "Invalid GCP machine type"),
            (["run", "--pull-dir", "/tmp/evil", "--dry-run", "--", "true"], "--pull-dir"),
            (["run", "--pull-dir", "data/research/../config", "--dry-run", "--", "true"], "--pull-dir"),
            (["run", "--pull-dir", "data/research/.", "--dry-run", "--", "true"], "--pull-dir"),
            (["run", "--pull-dir", "data/research//", "--dry-run", "--", "true"], "--pull-dir"),
            (["run", "--pull-dir", "data/research/./ml-venv", "--dry-run", "--", "true"], "--pull-dir"),
            (["run", "--pull-dir", "data/research//ml-venv", "--dry-run", "--", "true"], "--pull-dir"),
            (["run", "--pull-dir", "data/research/ml-venv", "--dry-run", "--", "true"], "ml-venv"),
            (["run", "--gcs-out", "exp1", "--dry-run", "--", "true"], "requires --pull-dir"),
            (["run", "--pull-dir", "data/research/ok", "--gcs-out", "../evil", "--dry-run", "--", "true"], "--gcs-out"),
        ]
        for args, expected in cases:
            with self.subTest(args=args):
                proc = subprocess.run(
                    ["bash", str(SCRIPT), *args],
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn(expected, proc.stderr)

    def test_run_lifecycle_b64_cmd_flags_excludes_and_auto_delete(self) -> None:
        complex_cmd = "cargo test --release && echo 'quoted; $(date)' | cat"
        for remote_exit in (0, 7):
            with self.subTest(remote_exit=remote_exit), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                repo = _make_fake_repo(tmp)
                # Put SSH key in a directory with spaces to test macOS openrsync -e quoting!
                key_dir = tmp / "my ssh keys"
                key_dir.mkdir()
                ssh_key = key_dir / "fake key"
                ssh_key.write_text("PRIVATE", encoding="utf-8")
                (key_dir / "fake key.pub").write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITEST dev@mac\n", encoding="utf-8")
                state_file = tmp / "state.json"
                log_file = tmp / "calls.jsonl"
                bin_dir = _make_fake_cli_bin(tmp, state_file, log_file, remote_exit=remote_exit)

                env = {
                    **os.environ,
                    "PATH": f"{bin_dir}:{os.environ['PATH']}",
                    "DAYTRADER_REPO_ROOT": str(repo),
                    "DAYTRADER_SSH_KEY": str(ssh_key),
                }
                proc = subprocess.run(
                    [
                        "bash",
                        str(SCRIPT),
                        "run",
                        "--max-hours",
                        "2",
                        "--pull-dir",
                        "data/research/out-test",
                        "--",
                        complex_cmd,
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(proc.returncode, remote_exit, proc.stderr)
                state = json.loads(state_file.read_text(encoding="utf-8"))
                self.assertFalse(state["exists"], "Ephemeral VM must be deleted on exit")
                self.assertTrue(state.get("deleted"))

                # Startup script must be valid bash syntax!
                syntax = subprocess.run(["bash", "-n"], input=state["startup_script"], capture_output=True, text=True)
                self.assertEqual(syntax.returncode, 0, syntax.stderr)
                self.assertIn("snap wait system seed.loaded", state["startup_script"])
                self.assertIn("sshd -t", state["startup_script"])

                create_args = state["create_args"]
                for req in (
                    "--max-run-duration=2h",
                    "--instance-termination-action=DELETE",
                    "--boot-disk-auto-delete",
                    "--boot-disk-type=pd-ssd",
                    "--provisioning-model=STANDARD",
                    "--maintenance-policy=TERMINATE",
                    "--no-restart-on-failure",
                    "--scopes=https://www.googleapis.com/auth/devstorage.read_write,https://www.googleapis.com/auth/logging.write",
                    "--labels=project=ai-daytrader,role=ephemeral-research,managed-by=gcp-research-vm",
                    "--metadata=block-project-ssh-keys=true",
                ):
                    self.assertIn(req, create_args)

                calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
                decoded = [c["cmd"] for c in calls if c["bin"] == "ssh_decoded_cmd"]
                self.assertEqual(decoded, [complex_cmd])

                rsync_calls = [c["args"] for c in calls if c["bin"] == "rsync"]
                self.assertEqual(len(rsync_calls), 2 if remote_exit == 0 else 1)
                self.assertIn("--exclude=*.env", rsync_calls[0])
                self.assertIn("--exclude=*.db", rsync_calls[0])
                # Verify single-quoted path with spaces in rsync -e!
                e_idx = rsync_calls[0].index("-e")
                self.assertIn(f"'{ssh_key}'", rsync_calls[0][e_idx + 1])
                if remote_exit == 0:
                    self.assertIn("--no-links", rsync_calls[1])
                    self.assertIn("--no-specials", rsync_calls[1])
                    self.assertIn("--no-devices", rsync_calls[1])

    def test_bootstrap_failure_auto_deletes_even_with_keep_and_up(self) -> None:
        for extra_args in (["up"], ["run", "--keep", "--", "true"]):
            with self.subTest(extra_args=extra_args), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                repo = _make_fake_repo(tmp)
                ssh_key = tmp / "k"
                ssh_key.write_text("PRIVATE", encoding="utf-8")
                (tmp / "k.pub").write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITEST dev@mac\n", encoding="utf-8")
                state_file = tmp / "state.json"
                log_file = tmp / "calls.jsonl"
                bin_dir = _make_fake_cli_bin(tmp, state_file, log_file, bootstrap_state="FAILED")

                proc = subprocess.run(
                    ["bash", str(SCRIPT), *extra_args],
                    env={
                        **os.environ,
                        "PATH": f"{bin_dir}:{os.environ['PATH']}",
                        "DAYTRADER_REPO_ROOT": str(repo),
                        "DAYTRADER_SSH_KEY": str(ssh_key),
                    },
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)
                state = json.loads(state_file.read_text(encoding="utf-8"))
                self.assertFalse(state["exists"], "Broken VM must be deleted on bootstrap failure")

    def test_create_already_exists_preserves_preexisting_vm(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            repo = _make_fake_repo(tmp)
            ssh_key = tmp / "k"
            ssh_key.write_text("PRIVATE", encoding="utf-8")
            (tmp / "k.pub").write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITEST dev@mac\n", encoding="utf-8")
            state_file = tmp / "state.json"
            log_file = tmp / "calls.jsonl"
            bin_dir = _make_fake_cli_bin(tmp, state_file, log_file, create_fail_mode="already_exists")

            proc = subprocess.run(
                ["bash", str(SCRIPT), "run", "--", "true"],
                env={
                    **os.environ,
                    "PATH": f"{bin_dir}:{os.environ['PATH']}",
                    "DAYTRADER_REPO_ROOT": str(repo),
                    "DAYTRADER_SSH_KEY": str(ssh_key),
                },
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
            delete_calls = [c for c in calls if c["bin"] == "gcloud" and c["args"][:3] == ["compute", "instances", "delete"]]
            self.assertEqual(delete_calls, [], "Must never delete pre-existing VM on alreadyExists race")

    def test_delete_network_error_fails_loudly_not_already_absent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            repo = _make_fake_repo(tmp)
            state_file = tmp / "state.json"
            state_file.write_text(json.dumps({"exists": True, "labels": {"managed-by": "gcp-research-vm"}}))
            log_file = tmp / "calls.jsonl"
            bin_dir = _make_fake_cli_bin(tmp, state_file, log_file, delete_fail_mode="network_error")

            proc = subprocess.run(
                ["bash", str(SCRIPT), "down"],
                env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "DAYTRADER_REPO_ROOT": str(repo)},
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("Failed to delete", proc.stderr)
            self.assertNotIn("already absent", proc.stderr)

    def test_down_refuses_unmanaged_vm_or_prod_static_ip(self) -> None:
        for label, bad_state in (
            ("unmanaged", {"exists": True, "labels": {"managed-by": "manual"}}),
            ("prod_ip", {"exists": True, "labels": {"managed-by": "gcp-research-vm"}, "ip": "203.0.113.10"}),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                repo = _make_fake_repo(tmp)
                state_file = tmp / "state.json"
                state_file.write_text(json.dumps(bad_state))
                log_file = tmp / "calls.jsonl"
                bin_dir = _make_fake_cli_bin(tmp, state_file, log_file)

                proc = subprocess.run(
                    ["bash", str(SCRIPT), "down"],
                    env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "DAYTRADER_REPO_ROOT": str(repo)},
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertTrue(json.loads(state_file.read_text())["exists"])

    def test_rejects_private_key_as_pub_key_and_ancestor_symlink_pull_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            repo = _make_fake_repo(tmp)
            ssh_key = tmp / "k"
            ssh_key.write_text("PRIVATE", encoding="utf-8")
            (tmp / "k.pub").write_text("-----BEGIN OPENSSH PRIVATE KEY-----\n", encoding="utf-8")
            state_file = tmp / "state.json"
            log_file = tmp / "calls.jsonl"
            bin_dir = _make_fake_cli_bin(tmp, state_file, log_file)
            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "DAYTRADER_REPO_ROOT": str(repo),
                "DAYTRADER_SSH_KEY": str(ssh_key),
            }
            proc = subprocess.run(["bash", str(SCRIPT), "up"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("private key", proc.stderr.lower())
            # Preflight failure must NOT issue spurious gcloud delete calls!
            calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
            delete_calls = [c for c in calls if c["bin"] == "gcloud" and c["args"][:3] == ["compute", "instances", "delete"]]
            self.assertEqual(delete_calls, [])

            # Now test ancestor symlink escape on --pull-dir.
            (tmp / "k.pub").write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITEST dev@mac\n", encoding="utf-8")
            outside = tmp / "outside"
            outside.mkdir()
            (repo / "data" / "research" / "escape").symlink_to(outside)
            proc2 = subprocess.run(
                ["bash", str(SCRIPT), "run", "--pull-dir", "data/research/escape/sub", "--", "true"],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc2.returncode, 0)
            self.assertIn("symlink", proc2.stderr.lower())

    def test_sigterm_triggers_auto_delete_with_exit_143(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            repo = _make_fake_repo(tmp)
            ssh_key = tmp / "k"
            ssh_key.write_text("PRIVATE", encoding="utf-8")
            (tmp / "k.pub").write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITEST dev@mac\n", encoding="utf-8")
            state_file = tmp / "state.json"
            log_file = tmp / "calls.jsonl"
            bin_dir = _make_fake_cli_bin(tmp, state_file, log_file, sleep_in_remote=10.0)
            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "DAYTRADER_REPO_ROOT": str(repo),
                "DAYTRADER_SSH_KEY": str(ssh_key),
            }
            p = subprocess.Popen(
                ["bash", str(SCRIPT), "run", "--", "sleep 10"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            # Wait until VM is created and remote cmd started.
            deadline = time.time() + 10
            while time.time() < deadline:
                if log_file.exists() and "ssh_decoded_cmd" in log_file.read_text(encoding="utf-8"):
                    break
                time.sleep(0.1)
            p.send_signal(signal.SIGTERM)
            _, stderr = p.communicate(timeout=15)
            self.assertEqual(p.returncode, 143, stderr)
            state = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertFalse(state["exists"], "SIGTERM must auto-delete ephemeral VM")

    def test_status_and_down_fail_closed_on_describe_network_error(self) -> None:
        for subcmd in ("status", "down"):
            with self.subTest(subcmd=subcmd), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                repo = _make_fake_repo(tmp)
                state_file = tmp / "state.json"
                state_file.write_text(json.dumps({"exists": True, "describe_network_error": True}))
                log_file = tmp / "calls.jsonl"
                bin_dir = _make_fake_cli_bin(tmp, state_file, log_file)
                proc = subprocess.run(
                    ["bash", str(SCRIPT), subcmd],
                    env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "DAYTRADER_REPO_ROOT": str(repo)},
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertNotIn("$0 compute cost", proc.stdout)
                self.assertNotIn("already absent", proc.stderr)

    def test_run_reuse_with_keep_on_cold_start_preserves_new_vm(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            repo = _make_fake_repo(tmp)
            ssh_key = tmp / "k"
            ssh_key.write_text("PRIVATE", encoding="utf-8")
            (tmp / "k.pub").write_text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITEST dev@mac\n", encoding="utf-8")
            state_file = tmp / "state.json"
            log_file = tmp / "calls.jsonl"
            bin_dir = _make_fake_cli_bin(tmp, state_file, log_file)
            proc = subprocess.run(
                ["bash", str(SCRIPT), "run", "--reuse", "--keep", "--", "true"],
                env={
                    **os.environ,
                    "PATH": f"{bin_dir}:{os.environ['PATH']}",
                    "DAYTRADER_REPO_ROOT": str(repo),
                    "DAYTRADER_SSH_KEY": str(ssh_key),
                },
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            state = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertTrue(state["exists"], "--reuse --keep on cold start must keep the created VM")


if __name__ == "__main__":
    unittest.main()
