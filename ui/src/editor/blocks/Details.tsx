import { useT } from "../../i18n";
import { setAt } from "../../rule/edit";
import { type Rule, SEVERITIES, SKIPS, TIME_SEMANTICS } from "../../rule/model";
import { Card, Field, Segmented, TextField } from "../../ui";
import { useEditing } from "../context";
import { slug } from "../slug";
import { Chips, Duration, Select } from "./inputs";

/** What is missing before the rule can be saved. */
export interface Missing {
  name: boolean;
  id: boolean;
}

export function Details({ missing }: { missing: Missing }) {
  const t = useT();
  const { rule, stored, problems, edit } = useEditing();
  const set = (field: keyof Rule, value: unknown) => edit(setAt(rule, [field], value));

  function rename(name: string) {
    // the id follows the name until the user writes another one
    const follows = !stored && rule.id === slug(rule.name);
    edit({ ...rule, name, id: follows ? slug(name) : rule.id });
  }
  const noId = missing.id && rule.id === "";
  return (
    <Card title={t("details.title")}>
      <div className="details-grid">
        <TextField
          label={t("details.name")}
          value={rule.name}
          data-field="name"
          error={missing.name && rule.name.trim() === "" ? t("details.name.missing") : null}
          placeholder={t("details.name.example")}
          onChange={(e) => rename(e.target.value)}
        />
        <TextField
          label={t("details.id")}
          value={rule.id}
          data-field="id"
          readOnly={stored}
          spellCheck={false}
          error={noId ? t("details.id.missing") : problems.has("id") && rule.id !== "" ? t("problem.id") : null}
          hint={t(stored ? "details.id.fixed" : "details.id.hint")}
          onChange={(e) => set("id", e.target.value)}
        />
      </div>
      <Field label={t("details.description")}>
        {(control) => (
          <textarea
            {...control}
            rows={1}
            value={rule.description ?? ""}
            onChange={(e) => set("description", e.target.value)}
          />
        )}
      </Field>
      <div className="row wide details-row">
        <Segmented
          label={t("details.severity")}
          value={rule.severity ?? "info"}
          options={SEVERITIES.map((value) => ({ value, label: t(`severity.${value}`) }))}
          onChange={(value) => set("severity", value)}
        />
        <label className="check">
          <input
            type="checkbox"
            checked={rule.enabled ?? true}
            onChange={(e) => set("enabled", e.target.checked)}
          />
          {t("details.enabled")}
        </label>
      </div>
    </Card>
  );
}

export function Options() {
  const t = useT();
  const { rule, edit } = useEditing();
  const set = (field: keyof Rule, value: unknown) => edit(setAt(rule, [field], value));
  const byEventTime = rule.time_semantics === "event";
  return (
    <Card title={t("options.title")}>
      <div className="options-grid">
        <Chips
          label={t("options.partition")}
          hint={t("options.partition.hint")}
          placeholder={t("options.partition.example")}
          list="ps-fields"
          values={rule.partition_by ?? []}
          onChange={(values) => set("partition_by", values)}
        />
        <Chips
          label={t("options.tags")}
          hint={t("options.tags.hint")}
          values={rule.tags ?? []}
          onChange={(values) => set("tags", values)}
        />
        <div>
          <Duration
            label={t("options.cooldown")}
            value={rule.cooldown_ms ?? 0}
            empty={0}
            onChange={(ms) => set("cooldown_ms", ms)}
          />
          <p className="field-hint">{t("options.cooldown.hint")}</p>
        </div>
        <Select
          label={t("options.skip")}
          value={rule.skip ?? "skip_past_last"}
          options={SKIPS.map((value) => ({ value, label: t(`skip.${value}`) }))}
          onChange={(value) => set("skip", value)}
        />
        <Select
          label={t("options.time")}
          value={rule.time_semantics ?? "processing"}
          options={TIME_SEMANTICS.map((value) => ({ value, label: t(`time.${value}`) }))}
          onChange={(value) => set("time_semantics", value)}
        />
        {(byEventTime || String(rule.allowed_lateness_ms ?? 0) !== "0") && (
          <Duration
            label={t("options.lateness")}
            value={rule.allowed_lateness_ms ?? 0}
            empty={0}
            onChange={(ms) => set("allowed_lateness_ms", ms)}
          />
        )}
      </div>
    </Card>
  );
}
