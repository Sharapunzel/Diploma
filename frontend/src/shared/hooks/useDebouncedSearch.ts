import { useEffect, useState } from "react";

/** Coalesce keystrokes, but clear a remote filter immediately. */
export function useDebouncedSearch(value: string) {
  const [query, setQuery] = useState(value);
  useEffect(() => {
    if (query === value) return;
    if (!value) {
      setQuery("");
      return;
    }
    const timer = window.setTimeout(() => setQuery(value), 250);
    return () => window.clearTimeout(timer);
  }, [value, query]);
  return value ? query : "";
}
