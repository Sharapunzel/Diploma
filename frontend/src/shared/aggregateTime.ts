/** Duration and budget are both in seconds. */
export function activeWindowBudget(duration: number) {
  return Math.min((4 * duration) / 5, Math.max(1800, duration / 4), 86400);
}
