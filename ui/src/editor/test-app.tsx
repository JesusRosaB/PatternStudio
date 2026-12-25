/** The whole console on a stand-in for the server, for the tests of the editor. */
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { App } from "../App";
import { parseJson, toJson } from "../api/json";
import { setLang } from "../i18n";
import type { Rule } from "../rule/model";
import { draft } from "../state/draft";
import { session } from "../state/session";
import { trial } from "../state/trial";
import { type Call, json, type Reply, stubServer } from "../test-server";

export const fail = (status: number, code: string, details: unknown = null) =>
  json({ error: { code, message: `${code} message`, details } }, status);

export const RULE: Rule = {
  ir_version: 2,
  id: "hot",
  name: "Too hot",
  description: "",
  severity: "warning",
  enabled: true,
  tags: [],
  pattern: {
    kind: "event",
    stream: "sensors",
    alias: null,
    where: { kind: "cmp", field: "temperature", op: ">", value: 80 },
  },
  partition_by: ["sensor_id"],
  time_semantics: "processing",
  allowed_lateness_ms: 0,
  skip: "skip_past_last",
  cooldown_ms: 0,
  output: null,
};

export const storedOut = (rule: unknown, version = 1, updated = 1000) => ({
  rule,
  version,
  deploy_status: "deployed",
  deploy_error: null,
  created_at_ms: 1000,
  updated_at_ms: updated,
  invalid: null,
});
export const reply = (value: unknown, status = 200) => json(toJson(value), status);

const bare = (path: string) => path.split("?")[0]!;

/** Answers by "METHOD path", with its query or without it; what is not there gets an answer that suits an empty server. */
export type Routes = Record<string, (call: Call) => Reply>;

export async function openApp(hash: string, routes: Routes = {}) {
  window.location.hash = hash;
  const calls = stubServer((call) => {
    const own = routes[`${call.method} ${call.path}`] ?? routes[`${call.method} ${bare(call.path)}`];
    if (own) return own(call);
    switch (call.path) {
      case "/v2/health":
        return json({ status: "ok", version: "2.0.0", limits: {} });
      case "/v2/templates":
        return reply({ high_temperature: { ...RULE, id: "tpl_high_temperature", name: "Alta" } });
      case "/v2/streams":
        return json({ streams: [] });
      case "/v2/rules/validate":
        return reply({ valid: true, rule: parseJson(call.body!), errors: [], warnings: [] });
      case "/v2/explain":
        return json({ summary: "Raises an alert", steps: [], notes: [] });
      case "/v2/rules/hot":
        return reply(storedOut(RULE));
      default:
        return json({ rules: [] });
    }
  });
  const user = userEvent.setup();
  const view = render(<App />);
  const sent = (method: string, path: string) =>
    calls.filter((c) => c.method === method && (c.path === path || bare(c.path) === path));
  const bodyOf = (method: string, path: string) => parseJson(sent(method, path).at(-1)!.body!);
  return { user, calls, sent, bodyOf, ...view };
}

/** As a new tab in English, connected or not. */
export function freshTab() {
  sessionStorage.clear();
  session.reset();
  draft.reset();
  trial.reset();
  setLang("en");
}

export const promptBox = () => screen.getByRole("textbox", { name: /What do you want|What should change/ });
export const jsonBox = () => screen.getByRole("textbox", { name: "The rule as JSON" }) as HTMLTextAreaElement;
export const view = (name: "Blocks" | "Diagram" | "JSON") => screen.getByRole("radio", { name });
export const button = (name: string | RegExp) => screen.getByRole("button", { name });
