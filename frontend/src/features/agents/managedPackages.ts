export const managedAgentPackages = [
  {
    value: "ubuntu2404",
    label: "Ubuntu 24.04 x64",
    file: "diploma-managed-agent_0.1.7+ubuntu2404_amd64.deb",
    sha256: "1f52df50fbbf4fb993197a8d3aa07d0ee6347f7af02101fb503f95938946bfc6",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "ubuntu2604",
    label: "Ubuntu 26.04 x64",
    file: "diploma-managed-agent_0.1.7+ubuntu2604_amd64.deb",
    sha256: "368ea84b6aab4de2486fa5637600f02168c663380c51446b6f1e87213c859787",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "debian13",
    label: "Debian 13 x64",
    file: "diploma-managed-agent_0.1.7+debian13_amd64.deb",
    sha256: "21d3fd2d0b141aad4a424c74e34dcebc6f2ff185f3f73a424546280a4910f716",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "rocky",
    label: "Rocky Linux 9.5 / 10.3 x64",
    file: "diploma-managed-agent-0.1.7-1.x86_64.rpm",
    sha256: "06cc29d57d41f800ad2b1fe89ade04d6795c0ca2acade76fcce0893912d1680f",
    install: "sudo rpm -Uvh <пакет.rpm>",
  },
  {
    value: "windows",
    label: "Windows 11 x64",
    file: "diploma-managed-agent_0.1.7_windows11_x64.msi",
    sha256: "aee8889be6e39befb85966f75a1392c3579b6ac2ddbf4e2ed60a3bc9cd52df4c",
    install: "Установите MSI с правами администратора",
  },
] as const;

export const managedAgentManifest = "SHA256SUMS-0.1.7.txt";
