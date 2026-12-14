import { durationText } from "../../features/detectors/settings";
import styles from "./TimeOfDayDial.module.css";

/** A schematic single-window sector. It never uses an event or working time. */
export function TimeOfDayDial({
  durationSeconds,
}: {
  durationSeconds: number;
}) {
  if (!Number.isFinite(durationSeconds) || durationSeconds <= 0) return null;
  const scale = Math.max(1, Math.ceil(1800 / durationSeconds));
  const shownSeconds = durationSeconds * scale;
  const angle = (shownSeconds / 86400) * Math.PI * 2;
  const point = (radians: number, radius: number) => ({
    x: 60 + Math.cos(radians) * radius,
    y: 60 + Math.sin(radians) * radius,
  });
  const first = point(-Math.PI / 2, 45);
  const last = point(-Math.PI / 2 + angle, 45);
  const middle = point(-Math.PI / 2 + angle / 2, 43);
  const sector = `M 60 60 L ${first.x} ${first.y} A 45 45 0 ${angle > Math.PI ? 1 : 0} 1 ${last.x} ${last.y} Z`;
  return (
    <figure className={styles.dial}>
      <svg
        viewBox="0 0 120 120"
        role="img"
        aria-label="Схематичный циферблат: доля суток одного окна и луч его середины"
      >
        <circle cx="60" cy="60" r="45" className={styles.face} />
        <path d={sector} className={styles.sector} />
        <line
          x1="60"
          y1="60"
          x2={middle.x}
          y2={middle.y}
          className={styles.middle}
        />
        <circle cx="60" cy="60" r="3" className={styles.center} />
      </svg>
      <figcaption>
        <strong>Одно окно: {durationText(durationSeconds)}</strong>
        <span>
          Доля суток:{" "}
          {((durationSeconds / 86400) * 100).toLocaleString("ru-RU", {
            maximumFractionDigits: 4,
          })}
          %.
        </span>
        <span>
          Масштаб рисунка:{" "}
          {scale === 1 ? "1:1" : `сектор увеличен в ${scale} раз`}.
        </span>
        <span>
          Сектор расположен условно. Луч обозначает середину реального окна,
          которую модель кодирует в сохранённом поясе. Рисунок не показывает
          рабочий период или наличие событий.
        </span>
      </figcaption>
    </figure>
  );
}
