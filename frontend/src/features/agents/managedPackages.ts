export const managedAgentPackages = [
  {
    value: "ubuntu2404",
    label: "Ubuntu 24.04 x64",
    file: "diploma-managed-agent_0.1.8+ubuntu2404_amd64.deb",
    sha256: "77e7a5919ae203e8be9a4f5d4b5c409f3ddc64ebd4c1780da580e625d61fdcd2",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "ubuntu2604",
    label: "Ubuntu 26.04 x64",
    file: "diploma-managed-agent_0.1.8+ubuntu2604_amd64.deb",
    sha256: "69bf27c7b329e8315811a468169a5c61d9697cbc264cc6fdce61aea4ef3705e9",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "debian13",
    label: "Debian 13 x64",
    file: "diploma-managed-agent_0.1.8+debian13_amd64.deb",
    sha256: "8232f8c7ff14e9ea64e99a3ea683cbc24acba56139c561f0b2a44ecc5e7f85ee",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "rocky",
    label: "Rocky Linux 9.5 / 10.3 x64",
    file: "diploma-managed-agent-0.1.8-1.x86_64.rpm",
    sha256: "8bda3922b28df7a6b6b85385081cf1661b612ee3a5042298487261c0f2817715",
    install: "sudo rpm -Uvh <пакет.rpm>",
  },
  {
    value: "windows",
    label: "Windows 11 x64",
    file: "diploma-managed-agent_0.1.8_windows11_x64.msi",
    sha256: "e2d5ba3110ceeb2dbf6939d9857fbcdfb6de08f254e81c7f3cbf31fa8b231f84",
    install: "Установите MSI с правами администратора",
  },
] as const;

export const managedAgentManifest = "SHA256SUMS-0.1.8.txt";
