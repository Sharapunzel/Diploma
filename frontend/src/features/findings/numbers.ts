type Numeric = number | string | null | undefined;

function decimal(raw: string | number) {
  const [mantissa, power = "0"] = String(raw).toLowerCase().split("e");
  const fraction = mantissa.split(".")[1]?.length ?? 0;
  return {
    digits: BigInt(mantissa.replace(".", "")),
    power: Number(power) - fraction,
  };
}

function aligned(values: (string | number)[]) {
  const parts = values.map(decimal);
  const power = Math.min(...parts.map((p) => p.power));
  return parts.map((p) => p.digits * 10n ** BigInt(p.power - power));
}

export function compareValues(a: Numeric, b: Numeric) {
  if (a == null || b == null) return Number(a == null) - Number(b == null);
  const [left, right] = aligned([a, b]);
  return left < right ? -1 : left > right ? 1 : 0;
}

export function contributionShares(values: number[]) {
  const weights = aligned(values);
  const sum = weights.reduce((s, n) => s + n, 0n);
  return weights.map((n) => ({
    significant: n * 20n > sum,
    share: sum ? Number((n * 10_000_000_000n) / sum) / 10_000_000_000 : 0,
  }));
}
