import { useMemo, useState } from "react";
import { Checkbox } from "antd";
import { parse, stringify } from "lossless-json";

type Props = {
  log: string;
  className?: string;
};

export function SampleLogView({ log, className }: Props) {
  const [formatted, setFormatted] = useState(true);
  const pretty = useMemo(() => {
    try {
      const value: unknown = parse(log);
      if (value === null || typeof value !== "object") return null;
      return stringify(value, undefined, 2) ?? null;
    } catch {
      return null;
    }
  }, [log]);

  return (
    <>
      {pretty !== null && (
        <Checkbox
          checked={formatted}
          onChange={(event) => setFormatted(event.target.checked)}
        >
          Форматировать JSON
        </Checkbox>
      )}
      <pre className={className}>
        {formatted && pretty !== null ? pretty : log}
      </pre>
    </>
  );
}
