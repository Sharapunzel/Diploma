import { useState } from "react";
import { Input, Select } from "antd";
import {
  calendarInstants,
  displayTime,
  localCalendar,
} from "../../features/aggregates/time";
import { FieldHelp } from "../../shared/ui/FieldHelp";
import styles from "./Detectors.module.css";
import createStyles from "./DetectorCreate.module.css";

export function DetectorDateField({
  field,
  label,
  help,
  value,
  onChange,
  zone,
  disabled,
  error,
}: {
  field: string;
  label: string;
  help: string;
  value: string;
  onChange: (value: string) => void;
  zone: string;
  disabled: boolean;
  error?: string;
}) {
  const [wall, setWall] = useState<{
    local: string;
    utc: string;
    zone: string;
  } | null>(null);
  const edit = wall?.utc === value ? wall : null;
  const inputZone = !value && edit?.local ? edit.zone : zone;
  const local =
    edit?.zone === inputZone ? edit.local : localCalendar(value, inputZone);
  const options = local ? calendarInstants(local, inputZone) : [];
  const message =
    local && !options.length
      ? "Такого местного времени в этом поясе нет. Выберите другой момент."
      : error;
  return (
    <div className={styles.field}>
      <div className={styles.inline}>
        <label htmlFor={field}>{label}</label>
        <FieldHelp
          name={label}
          text={`${help} Ввод в часовом поясе ${inputZone}.`}
        />
      </div>
      <Input
        id={field}
        className={createStyles.dateInput}
        type="datetime-local"
        step="1"
        value={local}
        disabled={disabled}
        aria-required="true"
        aria-invalid={!!message}
        aria-describedby={message ? `${field}-error` : undefined}
        onChange={(event) => {
          const local = event.target.value;
          const matches = calendarInstants(local, inputZone);
          const utc = matches.length === 1 ? matches[0] : "";
          setWall(local ? { local, utc, zone: inputZone } : null);
          onChange(utc);
        }}
      />
      {inputZone !== zone && (
        <span>
          Незавершённый ввод в поясе {inputZone}. Очистите поле, чтобы ввести
          время в поясе {zone}.
        </span>
      )}
      {options.length > 1 && (
        <Select
          aria-label={`${label} · смещение`}
          placeholder="Выберите смещение в повторяющийся час"
          disabled={disabled}
          value={options.find(
            (instant) => Date.parse(instant) === Date.parse(value),
          )}
          options={options.map((instant) => ({
            value: instant,
            label: displayTime(instant, inputZone),
          }))}
          onChange={(utc: string) => {
            setWall({ local, utc, zone: inputZone });
            onChange(utc);
          }}
        />
      )}
      {message && (
        <span className={styles.error} id={`${field}-error`} role="alert">
          {message}
        </span>
      )}
    </div>
  );
}
