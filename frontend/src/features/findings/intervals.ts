// API timestamps have microsecond precision. Only pass whole milliseconds
// through Date, including for instants before the Unix epoch.
export function timestampUs(value: string | null) {
  if (!value) return null;
  const tail = /\.(\d{3})(\d{1,3})/.exec(value);
  const ms = Date.parse(tail ? value.replace(tail[0], "." + tail[1]) : value);
  if (!Number.isFinite(ms)) return null;
  return BigInt(ms) * 1000n + (tail ? BigInt(tail[2].padEnd(3, "0")) : 0n);
}

export function isoTime(us: bigint) {
  const tail = ((us % 1000n) + 1000n) % 1000n;
  const iso = new Date(Number((us - tail) / 1000n)).toISOString();
  return tail ? iso.slice(0, -1) + String(tail).padStart(3, "0") + "Z" : iso;
}

export function histogramRange(from: string, to: string, count: number) {
  const start = timestampUs(from);
  const end = timestampUs(to);
  if (start === null || end === null || end <= start || !count) return null;
  const duration = end - start;
  const size = BigInt(count);
  // A record at t is in bin floor((t - start) * N / D). The first whole
  // microsecond in bin i is therefore start + ceil(i * D / N).
  return {
    duration,
    fractional:
      start % 1_000_000n !== 0n || duration % (size * 1_000_000n) !== 0n,
    edge(i: number) {
      if (i === 0) return from;
      if (i === count) return to;
      return isoTime(start + (BigInt(i) * duration + size - 1n) / size);
    },
    index(value: string | null) {
      const t = timestampUs(value);
      if (t === null || t < start || t >= end) return null;
      return Number(((t - start) * size) / duration);
    },
  };
}
