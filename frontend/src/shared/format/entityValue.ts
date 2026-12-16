/** Only unquote JSON strings. Parsing numeric identities can lose precision. */
export function entityValue(json: string) {
  if (json.startsWith('"')) {
    try {
      const value: unknown = JSON.parse(json);
      if (typeof value === "string") return value;
    } catch {
      return json;
    }
  }
  return json;
}

/** Keep ordinary strings (in particular copied paths) usable as search terms. */
export function entityLabel(json: string, type?: string | null) {
  const value = entityValue(json);
  if (type === "number") return value + " (число)";
  if (type === "boolean") return value + " (логическое)";
  if (
    type === "string" &&
    /^(?:true|false|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?)$/i.test(value)
  )
    return value + " (строка)";
  return value;
}
