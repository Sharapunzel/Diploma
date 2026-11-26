const number = new Intl.NumberFormat("ru-RU", {
  maximumFractionDigits: 2,
  useGrouping: false,
});

export const percent = new Intl.NumberFormat("ru-RU", {
  style: "percent",
  maximumFractionDigits: 2,
});

export function measurement(value: string | number | null | undefined) {
  if (value == null) return "Нет данных";
  // Intl accepts exact decimal strings. The TypeScript overload is narrower.
  return number.format(value as number);
}

export function exactMeasurement(value: string | null) {
  return value?.replace(".", ",") ?? "Нет данных";
}

export function featureCaption(name: string | null | undefined, index: number) {
  const automatic = /^feature_(\d+)$/i.exec(name?.trim() ?? "");
  return automatic
    ? `Признак ${automatic[1]}`
    : name?.trim() || `Признак ${index + 1}`;
}
