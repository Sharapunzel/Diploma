export const managedAgentPackages = [
  {
    value: "ubuntu2404",
    label: "Ubuntu 24.04 x64",
    file: "diploma-managed-agent_0.1.10+ubuntu2404_amd64.deb",
    sha256: "948b811c3b3bac44fb9b58db66774b575549cf3d4861dd4d5b54131b6acb0129",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "ubuntu2604",
    label: "Ubuntu 26.04 x64",
    file: "diploma-managed-agent_0.1.10+ubuntu2604_amd64.deb",
    sha256: "1cdf48e4cf809deb7c2275b4115c551e18cd389381bc997d44740f7dcf08c6a9",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "debian13",
    label: "Debian 13 x64",
    file: "diploma-managed-agent_0.1.10+debian13_amd64.deb",
    sha256: "1c5e030b82e7701da9ba1e1defb79ed8c0b1efe0669fff530493437df6d5041d",
    install: "sudo dpkg -i <пакет.deb>",
  },
  {
    value: "rocky",
    label: "Rocky Linux 9.5 / 10.3 x64",
    file: "diploma-managed-agent-0.1.10-1.x86_64.rpm",
    sha256: "ed6347939ec13954168ede68ec6896d30306c638945ceb3479e8669dbe06c193",
    install: "sudo rpm -Uvh <пакет.rpm>",
  },
  {
    value: "windows",
    label: "Windows 11 x64",
    file: "diploma-managed-agent_0.1.10_windows11_x64.msi",
    sha256: "e6408a8b4844e84798df7ea7a5b0ce48eff1357a19456d3a032a6a759fb58528",
    install: "Установите MSI с правами администратора",
  },
] as const;

export const managedAgentManifest = "SHA256SUMS-0.1.10.txt";
