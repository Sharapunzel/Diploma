import { useEffect, useState } from "react";
import type {
  DetectorActivityPage,
  DetectorActivityPeriod,
} from "../../app/api/detectors";

type LoadActivity = (
  period: DetectorActivityPeriod,
  signal: AbortSignal,
) => Promise<DetectorActivityPage>;

type ReadState = {
  request: { load: LoadActivity; period: DetectorActivityPeriod };
  settled: boolean;
  displayed?: { data: DetectorActivityPage; period: DetectorActivityPeriod };
  error?: unknown;
};

export function useActivityRead(
  load: LoadActivity,
  period: DetectorActivityPeriod,
) {
  const [state, setState] = useState<ReadState>({
    request: { load, period },
    settled: false,
  });
  const { request, settled, displayed, error } = state;

  if (request.load !== load) {
    setState({ request: { load, period }, settled: false });
  } else if (
    settled &&
    error === undefined &&
    (request.period.timestamp_from !== period.timestamp_from ||
      request.period.timestamp_to !== period.timestamp_to)
  ) {
    // A moving range waits for the active read, then uses the newest bounds.
    setState({ request: { load, period }, settled: false, displayed });
  }

  useEffect(() => {
    const controller = new AbortController();
    function finish(result: Pick<ReadState, "displayed" | "error">) {
      if (controller.signal.aborted) return;
      setState((current) =>
        current.request === request
          ? { ...current, ...result, settled: true }
          : current,
      );
    }
    void request.load(request.period, controller.signal).then(
      (data) =>
        finish({
          displayed: { data, period: request.period },
          error: undefined,
        }),
      (error: unknown) => finish({ error }),
    );
    return () => controller.abort();
  }, [request]);

  return {
    displayed,
    loading: !settled,
    error,
    retry: () =>
      setState({ request: { load, period }, settled: false, displayed, error }),
  };
}
