"""Run the installed Linux bundle against isolated control and Kafka services."""

from __future__ import annotations

import hashlib
import hmac
import json
import shutil
import subprocess
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic
from managed_agent_prototype import invoke, kafka_options, make_volume, remove_volume

RELEASE = "0.1.11"
AGENT_BIN = "/opt/diploma-managed-agent/managed-agent"
PACKAGE_IMAGES = {"ubuntu2404": "ubuntu:24.04", "ubuntu2604": "ubuntu:26.04",
                  "debian13": "debian:13", "rocky95": "rockylinux/rockylinux:9.5",
                  "rocky103": "rockylinux/rockylinux:10.3"}
DEFAULT_TARGETS = tuple(PACKAGE_IMAGES)
# These modules are used by the Python test server and the Tail fixture only.
# No agent entry point, runtime or packaging code is mounted in the guest.
PROBE_MODULES = ("__init__", "control", "fluent_config", "identity", "ingest", "state")
SYSTEMCTL_STUB = "managed_agent_package_systemctl_stub.sh"
PROBE_SCRIPTS = (
    SYSTEMCTL_STUB,
    "managed_agent_runtime_probe.py",
    "managed_agent_control_server.py",
    "managed_agent_forward_https_client.py",
    "managed_agent_tail_buffer_probe.py",
)


def stage_systemctl(project_root: Path, destination: Path) -> None:
    # A Windows checkout may use CRLF, including on the Linux shebang.
    content = (project_root / "scripts" / SYSTEMCTL_STUB).read_bytes()
    destination.write_bytes(content.replace(b"\r\n", b"\n"))


def stage_probe_product(project_root: Path, staging: Path) -> None:
    """Stage only the modules needed by the independent Python test tools."""
    package = staging / "managed_agent"
    scripts = staging / "scripts"
    package.mkdir(parents=True, exist_ok=False)
    scripts.mkdir()
    for module in PROBE_MODULES:
        source = project_root / "managed_agent" / f"{module}.py"
        shutil.copy2(source, package / source.name)
    for name in PROBE_SCRIPTS:
        if name == SYSTEMCTL_STUB:
            stage_systemctl(project_root, scripts / name)
        else:
            shutil.copy2(project_root / "scripts" / name, scripts / name)


def checked_package(package_dir: Path, target: str) -> Path:
    """Select the final package by exact name and verify its release manifest."""
    if target not in PACKAGE_IMAGES:
        raise ValueError(f"unknown managed package target: {target}")
    if target.startswith("rocky"):
        name = f"diploma-managed-agent-{RELEASE}-1.x86_64.rpm"
    else:
        name = f"diploma-managed-agent_{RELEASE}+{target}_amd64.deb"
    package = package_dir / name
    if not package.is_file() or package.resolve() != package:
        raise FileNotFoundError(package)
    manifest = package_dir / f"SHA256SUMS-{RELEASE}.txt"
    if not manifest.is_file() or manifest.resolve() != manifest:
        raise FileNotFoundError(manifest)
    entries = [line.split("  ", 1) for line in manifest.read_text(
        encoding="utf-8").splitlines() if line.strip()]
    expected = [digest for digest, name in entries if name == package.name]
    if len(expected) != 1 or len(expected[0]) != 64 or any(
            character not in "0123456789abcdef" for character in expected[0]):
        raise ValueError("final package manifest entry is missing or ambiguous")
    actual = hashlib.sha256(package.read_bytes()).hexdigest()
    if not hmac.compare_digest(actual, expected[0]):
        raise ValueError("final package SHA-256 does not match manifest")
    return package


def stage_probe_package(package_dir: Path, target: str, staging: Path) -> Path:
    """Expose only the verified target package and its release manifest."""
    package = checked_package(package_dir, target)
    staging.mkdir(parents=True, exist_ok=False)
    shutil.copy2(package, staging / package.name)
    shutil.copy2(package_dir / f"SHA256SUMS-{RELEASE}.txt", staging)
    return checked_package(staging, target)


def verify_installation(env: dict[str, str], name: str, target: str) -> None:
    """Verify the actual guest and installed package before starting any helper."""
    distro, release = PACKAGE_IMAGES[target].split(":")
    rpm = target.startswith("rocky")
    expected_os = f"{'rocky' if rpm else distro} {release} x86_64"
    expected_target = ("Rocky Linux 9.5 and 10.3, x86_64" if rpm else
                       f"Ubuntu {release} LTS" if distro == "ubuntu" else f"Debian {release}")
    expected_package = (f"diploma-managed-agent {RELEASE}-1 x86_64" if rpm else
                        f"diploma-managed-agent {RELEASE}+{target} amd64")
    expected_version = f"managed-agent {RELEASE}; requires Fluent Bit 5.2.1"

    def guest(*command: str) -> str:
        return invoke(["docker", "exec", name, *command], env, capture=True, timeout=30)

    actual_os = guest("sh", "-ec",
                      'test -z "${PYTHONPATH-}${PYTHONHOME-}"; . /etc/os-release; '
                      'printf "%s %s " "$ID" "$VERSION_ID"; uname -m')
    package = (guest("rpm", "-q", "--qf", "%{NAME} %{VERSION}-%{RELEASE} %{ARCH}",
                     "diploma-managed-agent") if rpm else
               guest("dpkg-query", "-W", "-f=${Package} ${Version} ${Architecture}",
                     "diploma-managed-agent"))
    version = guest(AGENT_BIN, "version")
    manifest = json.loads(guest("cat", "/opt/diploma-managed-agent/BUILD-MANIFEST.json"))
    fluent_sha = guest("sha256sum", "/opt/diploma-managed-agent/fluent-bit").split()[0]
    evidence = {"target": target, "os": actual_os, "package": package, "agent": version,
                "manifest_target": manifest.get("target"),
                "manifest_version": manifest.get("agent_version"), "fluent_sha256": fluent_sha}
    print("Managed installed identity=" + json.dumps(evidence), flush=True)
    if actual_os != expected_os:
        raise RuntimeError(f"Installed OS or architecture mismatch, expected {expected_os}")
    if package != expected_package:
        raise RuntimeError(f"Installed package mismatch, expected {expected_package}")
    if version != expected_version or manifest.get("agent_version") != RELEASE:
        raise RuntimeError(f"Installed agent version mismatch, expected {expected_version}")
    if manifest.get("target") != expected_target:
        raise RuntimeError("Installed agent manifest target mismatch")
    if (manifest.get("fluent_bit_version") != "5.2.1"
            or manifest.get("fluent_bit_binary_sha256") != fluent_sha):
        raise RuntimeError("Installed Fluent Bit manifest mismatch")


def container_step(env: dict[str, str], name: str, stage: str, script: str,
                   *log_paths: str, secrets_to_redact: tuple[str, ...] = ()) -> None:
    """Report a bounded, redacted package-manager tail on failure."""
    result = subprocess.run(["docker", "exec", name, "sh", "-c", script],
                            env=env, text=True, capture_output=True,
                            check=False, timeout=1800 if stage in {"apt", "dnf", "venv"} else 240)
    if result.returncode == 0:
        return
    tails = []
    for path in log_paths:
        read = subprocess.run(["docker", "exec", name, "tail", "-n", "25", path],
                              env=env, text=True, capture_output=True,
                              check=False, timeout=15)
        if read.returncode == 0:
            tails.append(f"{Path(path).name}: {read.stdout[-2400:]}")
    detail = "\n".join(tails) or (result.stderr or result.stdout)[-2400:]
    for secret in secrets_to_redact:
        if secret:
            detail = detail.replace(secret, "[redacted]")
    raise RuntimeError(f"Managed package {stage} failed (exit {result.returncode}):\n{detail}")


def run_package_probe(env: dict[str, str], project: str, package_dir: Path,
                      run: Path, target: str = "all") -> None:
    package_dir = package_dir.resolve(strict=True)
    root = Path(__file__).resolve().parent.parent
    if not package_dir.is_relative_to(root):
        raise ValueError("package directory must be within workspace")
    run = run.resolve(strict=True)
    if run.parent != (root / ".test_runs" / "runs").resolve(strict=True):
        raise ValueError("probe run directory must be isolated")
    targets = DEFAULT_TARGETS if target == "all" else (target,)
    for selected in targets:
        _run_one_package_probe(env, project, package_dir, run, selected)


def _run_one_package_probe(env: dict[str, str], project: str, package_dir: Path,
                           run: Path, target: str) -> None:
    root = Path(__file__).resolve().parent.parent
    staging = run / f"managed-agent-package-input-{target}"
    staging.mkdir()
    stage_probe_product(root, staging)
    package_staging = run / f"managed-agent-package-files-{target}"
    image = PACKAGE_IMAGES[target]
    package = stage_probe_package(package_dir, target, package_staging)
    print(f"Managed final package={package.name}; sha256={hashlib.sha256(package.read_bytes()).hexdigest()}",
          flush=True)
    password = Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).resolve(strict=True)
    topics = [f"runtime-{project.replace('_', '-')[:18]}-{target}-{suffix}"
              for suffix in ("a", "b", "test", "fault")]
    admin = AdminClient(kafka_options(env))
    created = admin.create_topics([NewTopic(name, num_partitions=1,
                                             replication_factor=1) for name in topics])
    for future in created.values():
        future.result(20)
    secrets_to_redact = (password.read_text(encoding="utf-8").strip(),)
    print("Kafka principal belongs to isolated HTTPS test server; agent has no broker identity",
          flush=True)
    name = f"{project}-installed-agent-{target}"
    volume = f"{project}_installed_agent_state_{target}"
    try:
        make_volume(env, project, volume)
        invoke(["docker", "run", "-d", "--name", name,
                "--label", f"diploma.prototype.project={project}",
                "--network", f"{project}_internal", "--memory", "1024m",
                "--cpus", "1", "--cap-add", "DAC_READ_SEARCH", "--mount",
                f"type=bind,source={staging},target=/probe/product,readonly",
                "--mount", f"type=bind,source={package_staging},target=/probe/packages,readonly",
                "--mount", f"type=bind,source={password},target=/probe/password,readonly",
                "--mount", f"type=volume,source={volume},target=/probe/state",
                "-e", "DEBIAN_FRONTEND=noninteractive", image, "sleep", "infinity"],
               env, capture=True, timeout=60)
        container_step(env, name, "probe mount boundary",
                       "test ! -e /probe/product/.dev && "
                       "test ! -e /probe/product/harness && "
                       "test ! -e /probe/product/managed_agent/runtime.py && "
                       "test ! -e /probe/product/managed_agent/__main__.py && "
                       "test $(find /probe/packages -maxdepth 1 -type f | wc -l) -eq 2")
        print("Managed package probe mount=allowlisted product and probe files only",
              flush=True)
        if target.startswith("rocky"):
            container_step(env, name, "dnf", "dnf install -y -q "
                           "--setopt=minrate=65536 --setopt=timeout=20 --setopt=max_parallel_downloads=6 "
                           "--setopt=install_weak_deps=False systemd python3.12 "
                           "python3.12-pip util-linux >/probe/state/dnf.log 2>&1",
                           "/probe/state/dnf.log")
            helper_python = "python3.12"
        else:
            container_step(env, name, "apt", "(apt-get update -qq && apt-get install -y -qq "
                           "--no-install-recommends systemd python3 python3-venv util-linux) "
                           ">/probe/state/apt.log 2>&1", "/probe/state/apt.log")
            helper_python = "python3"
        container_step(env, name, "systemctl stub", "install -d -m 755 "
                       "/probe/state/systemctl-bin && install -m 755 "
                       "/probe/product/scripts/managed_agent_package_systemctl_stub.sh "
                       "/probe/state/systemctl-bin/systemctl")
        package_guest = f"/probe/packages/{package.name}"
        if target.startswith("rocky"):
            install_command = f"rpm -ivh {package_guest}"
            install_stage = "rpm install"
        else:
            install_command = f"dpkg -i {package_guest}"
            install_stage = "dpkg install"
        container_step(env, name, install_stage, "PATH=/probe/state/systemctl-bin:$PATH "
                       f"{install_command} >/probe/state/install.log 2>&1",
                       "/probe/state/install.log", secrets_to_redact=secrets_to_redact)
        verify_installation(env, name, target)
        print("Managed container maintainer script: offline unit enable; service restart skipped",
              flush=True)
        container_step(env, name, "venv", f"{helper_python} -m venv /probe/state/venv && "
                       "/probe/state/venv/bin/pip install -q --no-cache-dir "
                       "cryptography==50.0.1 httpx==0.28.1 "
                       "confluent-kafka==2.15.1 msgpack==1.1.2 "
                       ">/probe/state/venv.log 2>&1", "/probe/state/venv.log",
                       secrets_to_redact=secrets_to_redact)
        unit = invoke(["docker", "exec", name, "sh", "-c", (
            "systemd-analyze verify /usr/lib/systemd/system/diploma-managed-agent.service "
            "&& systemctl is-enabled diploma-managed-agent.service "
            "&& /opt/diploma-managed-agent/fluent-bit-wrapper --version")],
            env, capture=True, timeout=30)
        if "enabled" not in unit or "v5.2.1" not in unit:
            raise RuntimeError("installed service unit or Fluent Bit version mismatch")
        print("Managed installed unit=" + json.dumps({
            "enabled": True, "fluent_bit": "5.2.1"}), flush=True)
        tail_probe = subprocess.run([
            "docker", "exec", name,
            "/probe/state/venv/bin/python", "-IB", "-c",
            ("import runpy,sys; sys.path.insert(0,'/probe/product'); "
             "runpy.run_path(sys.argv[1],run_name='__main__')"),
            "/probe/product/scripts/managed_agent_tail_buffer_probe.py"],
            env=env, text=True, capture_output=True, check=False, timeout=90)
        if tail_probe.returncode:
            raise RuntimeError("Installed Tail boundary probe failed:\n" +
                               (tail_probe.stdout + tail_probe.stderr)[-2000:])
        print(tail_probe.stdout.strip(), flush=True)
        probe = subprocess.run([
            "docker", "exec", name,
            "/probe/state/venv/bin/python", "-IB",
            "/probe/product/scripts/managed_agent_runtime_probe.py",
            "--topic-a", topics[0], "--topic-b", topics[1],
            "--test-topic", topics[2], "--fault-topic", topics[3]],
            env=env, text=True, capture_output=True,
            check=False, timeout=240)
        if probe.returncode:
            diagnostics = subprocess.run([
                "docker", "exec", name, "sh", "-c", (
                "tail -30 /probe/state/agent/service.log; "
                "find /probe/state/agent/fluent -name fluent-bit.log "
                "-exec tail -20 {} \\;")], env=env, text=True, capture_output=True,
                check=False, timeout=15)
            script_failure = probe.stdout + probe.stderr
            logs = diagnostics.stdout + diagnostics.stderr
            for secret in secrets_to_redact:
                script_failure = script_failure.replace(secret, "[redacted]")
                logs = logs.replace(secret, "[redacted]")
            raise RuntimeError("Installed agent probe failed:\n" +
                               script_failure[-3000:] + "\nDIAGNOSTICS:\n" + logs[-3000:])
        print(probe.stdout.strip(), flush=True)
        snapshot_code = ("import hashlib,json,sqlite3; "
                         "db=sqlite3.connect('/probe/state/agent/control.db'); "
                         "meta=db.execute(\"SELECT key,value FROM meta WHERE key IN "
                         "('agent_id','revision') ORDER BY key\").fetchall(); "
                         "sources=db.execute(\"SELECT source_id,kind,selector,topic,status,revision "
                         "FROM sources ORDER BY source_id\").fetchall(); "
                         "print(hashlib.sha256(json.dumps([meta,sources],sort_keys=True).encode()).hexdigest())")
        before_state = invoke(["docker", "exec", name, "/probe/state/venv/bin/python",
                               "-c", snapshot_code],
                              env, capture=True, timeout=15)
        remove_command = ("rpm -e diploma-managed-agent" if target.startswith("rocky")
                          else "dpkg -r diploma-managed-agent")
        container_step(env, name, "package remove", "PATH=/probe/state/systemctl-bin:$PATH "
                       f"{remove_command} >/probe/state/remove.log 2>&1",
                       "/probe/state/remove.log", secrets_to_redact=secrets_to_redact)
        container_step(env, name, "preserved state", "test -f /probe/state/agent/control.db")
        container_step(env, name, "package reinstall", "PATH=/probe/state/systemctl-bin:$PATH "
                       f"{install_command} >/probe/state/reinstall.log 2>&1",
                       "/probe/state/reinstall.log", secrets_to_redact=secrets_to_redact)
        verify_installation(env, name, target)
        after_state = invoke(["docker", "exec", name, "/probe/state/venv/bin/python",
                              "-c", snapshot_code],
                             env, capture=True, timeout=15)
        if before_state != after_state:
            raise RuntimeError("Managed package remove/reinstall changed agent state")
        preserved = invoke(["docker", "exec", name,
                            "/opt/diploma-managed-agent/managed-agent", "version"],
                           env, capture=True, timeout=15)
        print("Managed package remove/reinstall=" + json.dumps({
            "state_preserved": before_state == after_state,
            "state_sha256": after_state, "binary": preserved}), flush=True)
    finally:
        inspected = subprocess.run(["docker", "inspect", "--type", "container", name],
                                   env=env, text=True, capture_output=True, check=False)
        if inspected.returncode == 0:
            details = json.loads(inspected.stdout)
            if (len(details) != 1 or details[0]["Name"] != f"/{name}" or
                    details[0]["Config"]["Labels"].get(
                        "diploma.prototype.project") != project):
                raise RuntimeError("Installed agent container ownership mismatch")
            invoke(["docker", "rm", "-f", details[0]["Id"]], env, capture=True)
        remove_volume(env, project, volume)
