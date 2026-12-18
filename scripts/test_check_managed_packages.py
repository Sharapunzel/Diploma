"""Verify the download choices with small, checksum-valid release fixtures."""

import hashlib

import pytest

from scripts import check_managed_packages as packages

_RELEASE = "0.1.11"
_NAMES = {
    "ubuntu2404": "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb",
    "ubuntu2604": "diploma-managed-agent_0.1.11+ubuntu2604_amd64.deb",
    "debian13": "diploma-managed-agent_0.1.11+debian13_amd64.deb",
    "rocky": "diploma-managed-agent-0.1.11-1.x86_64.rpm",
    "windows": "diploma-managed-agent_0.1.11_windows11_x64.msi",
}


@pytest.fixture
def release(tmp_path, monkeypatch):
    catalog = tmp_path / "managedPackages.ts"
    monkeypatch.setattr(packages, "CATALOG", catalog)
    monkeypatch.setattr(packages, "PACKAGES", tmp_path)

    def write(*, old=(), manifest_version=_RELEASE, rocky103="...rockyPackage"):
        manifest = tmp_path / f"SHA256SUMS-{manifest_version}.txt"
        lines, choices = [], []
        for target, filename in _NAMES.items():
            if target in old:
                filename = filename.replace(_RELEASE, "0.1.10")
            data = filename.encode("ascii")
            (tmp_path / filename).write_bytes(data)
            digest = hashlib.sha256(data).hexdigest()
            lines.append(f"{digest}  {filename}\n")
            fields = f'file: "{filename}", sha256: "{digest}"'
            if target == "rocky":
                shared = f"const rockyPackage = {{ {fields}, }} as const;\n"
                choices.append('{ value: "rocky", ...rockyPackage },')
                if rocky103:
                    choices.append(f'{{ value: "rocky103", {rocky103} }},')
            else:
                choices.append(f'{{ value: "{target}", {fields} }},')
        manifest.write_text("".join(lines), encoding="utf-8")
        catalog.write_text(
            shared + "export const managedAgentPackages = [\n" + "\n".join(choices)
            + f'\n] as const;\nexport const managedAgentManifest = "{manifest.name}";\n',
            encoding="utf-8",
        )
        return catalog, manifest

    return write


def test_six_targets_share_five_release_packages_with_old_msi_beside_them(release, tmp_path, capsys):
    release()
    (tmp_path / _NAMES["windows"].replace(_RELEASE, "0.1.10")).write_bytes(b"rollback")
    packages.check()
    assert "Verified 5 UI packages against SHA256SUMS-0.1.11.txt" in capsys.readouterr().out


@pytest.mark.parametrize("old", [
    ("ubuntu2404", "ubuntu2604", "debian13", "rocky"),
    ("ubuntu2604",), ("rocky",), ("windows",),
])
def test_mixed_release_rejected_even_with_matching_hashes_and_manifest(release, old):
    _, manifest = release(old=old)
    for line in manifest.read_text(encoding="utf-8").splitlines():
        digest, filename = line.split("  ")
        assert hashlib.sha256((manifest.parent / filename).read_bytes()).hexdigest() == digest
    with pytest.raises(ValueError, match="release 0.1.11"):
        packages.check()


def test_old_manifest_cannot_select_an_entire_previous_release(release):
    release(old=_NAMES, manifest_version="0.1.10")
    with pytest.raises(ValueError, match="SHA256SUMS-0.1.11"):
        packages.check()


def test_rocky_103_cannot_be_omitted_even_when_all_five_files_exist(release):
    release(rocky103=None)
    with pytest.raises(ValueError, match="all six"):
        packages.check()


def test_rocky_103_must_share_95_rpm_and_checksum(release):
    wrong = "0" * 64
    release(rocky103=f'file: "{_NAMES["rocky"]}", sha256: "{wrong}"')
    with pytest.raises(ValueError, match="same RPM SHA-256"):
        packages.check()


def test_distinct_rocky_103_rpm_is_rejected_even_when_listed_and_correctly_hashed(release):
    extra = "diploma-managed-agent-0.1.11-2.x86_64.rpm"
    data = b"separate RPM"
    digest = hashlib.sha256(data).hexdigest()
    _, manifest = release(rocky103=f'file: "{extra}", sha256: "{digest}"')
    (manifest.parent / extra).write_bytes(data)
    with manifest.open("a", encoding="utf-8") as handle:
        handle.write(f"{digest}  {extra}\n")
    with pytest.raises(ValueError, match="for rocky103"):
        packages.check()


def test_swapped_ubuntu_choices_cannot_pass_by_matching_the_same_set_of_packages(release):
    catalog, _ = release()
    text = catalog.read_text(encoding="utf-8")
    text = text.replace('"ubuntu2404"', '"temporary"').replace('"ubuntu2604"', '"ubuntu2404"')
    catalog.write_text(text.replace('"temporary"', '"ubuntu2604"'), encoding="utf-8")
    with pytest.raises(ValueError, match="for ubuntu2604"):
        packages.check()


@pytest.mark.parametrize("damage,error", [
    ("duplicate", "duplicate package manifest"),
    ("manifest", "differ from release manifest"),
    ("file", "package SHA-256 mismatch"),
])
def test_release_hash_checks_are_preserved(release, damage, error):
    _, manifest = release()
    lines = manifest.read_text(encoding="utf-8").splitlines(keepends=True)
    if damage == "duplicate":
        lines.append(lines[0])
    elif damage == "manifest":
        lines[0] = "0" * 64 + lines[0][64:]
    else:
        (manifest.parent / _NAMES["rocky"]).write_bytes(b"damaged")
    manifest.write_text("".join(lines), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        packages.check()
