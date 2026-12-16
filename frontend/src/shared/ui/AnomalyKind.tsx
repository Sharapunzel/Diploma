import { Button, Dropdown, Select, Tag } from "antd";
import { DownOutlined } from "@ant-design/icons";
import { Link } from "react-router-dom";

type Kind = "general" | "entity";
const choices = [
  { value: "general", label: "Обычный" },
  { value: "entity", label: "Сущностный" },
] as const;
export function KindTag({ kind }: { kind?: Kind }) {
  return (
    <Tag color={kind === "entity" ? "purple" : "blue"}>
      {choices[kind === "entity" ? 1 : 0].label}
    </Tag>
  );
}
export function KindFilter({
  value,
  onChange,
}: {
  value?: Kind | "";
  onChange: (kind: Kind | "") => void;
}) {
  return (
    <label>
      Тип{" "}
      <Select
        aria-label="Тип"
        style={{ width: "100%" }}
        value={value ?? ""}
        options={[{ value: "" as const, label: "Все" }, ...choices]}
        onChange={onChange}
      />
    </label>
  );
}
export function CreateMenu({ path, label }: { path: string; label: string }) {
  return (
    <Dropdown
      trigger={["click"]}
      menu={{
        items: choices.map((c) => ({
          key: c.value,
          label: (
            <Link to={path + (c.value === "entity" ? "?kind=entity" : "")}>
              {c.label}
            </Link>
          ),
        })),
      }}
    >
      <Button type="primary" aria-label={label} aria-haspopup="menu">
        {label}
        <DownOutlined aria-hidden="true" />
      </Button>
    </Dropdown>
  );
}
