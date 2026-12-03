# -*- mode: python ; coding: utf-8 -*-
"""Onefile agent for Rocky 9.5+; use the target's ABI-compatible libgcc."""

a = Analysis(
    ['/src/packaging/agent_entry.py'],
    pathex=['/src'],
    binaries=[],
    datas=[],
    hiddenimports=[],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)
# The Rocky 9 builder can collect libgcc from a newer dependency wheel. That
# copy requires GLIBC_2.35, while stock Rocky 9.5 has GLIBC_2.34. Both target
# systems provide libgcc_s.so.1; resolve it from the installed OS at runtime.
a.binaries = [entry for entry in a.binaries if entry[0] != 'libgcc_s.so.1']
pyz = PYZ(a.pure)
exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    name='managed-agent',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
)
