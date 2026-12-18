const rockyPackage = {
  file: "diploma-managed-agent-0.1.11-1.x86_64.rpm",
  sha256: "78108379097e34292032ac98e3a524d16765bc97f083de966c440044328f43e4",
  install: "sudo rpm -ivh <пакет.rpm>",
} as const;

export const managedAgentPackages = [
  {
    value: "ubuntu2404",
    label: "Ubuntu 24.04 x64",
    file: "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb",
    sha256: "d2d5c46c62e032f0c3c5442e6dbb5f32c404b45a783f17bdd8743b43f462fed9",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "ubuntu2604",
    label: "Ubuntu 26.04 x64",
    file: "diploma-managed-agent_0.1.11+ubuntu2604_amd64.deb",
    sha256: "367aeae92e789200d85cd40f932893bbcc1dc86298ade988ca331fdbfc578af4",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "debian13",
    label: "Debian 13 x64",
    file: "diploma-managed-agent_0.1.11+debian13_amd64.deb",
    sha256: "4019f9150175c3226e8da7f2b2629250c21b20c1fc527b2f4407efc8b91dc2fd",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "rocky",
    label: "Rocky Linux 9.5 x64",
    ...rockyPackage,
  },
  {
    value: "rocky103",
    label: "Rocky Linux 10.3 x64",
    ...rockyPackage,
  },
  {
    value: "windows",
    label: "Windows 11 x64",
    file: "diploma-managed-agent_0.1.11_windows11_x64.msi",
    sha256: "b8f64ae5a18e60f5f8da0097e91c3c0d2ba982a5912a8b058918be4c81a1da40",
    install: "Установите MSI с правами администратора",
  },
] as const;

export const managedAgentManifest = "SHA256SUMS-0.1.11.txt";
