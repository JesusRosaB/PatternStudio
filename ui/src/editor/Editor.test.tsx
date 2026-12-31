import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { beforeEach, describe, expect, test } from "vitest";
import { parseJson, toJson } from "../api/json";
import { newRule, setAt } from "../rule/edit";
import type { Predicate } from "../rule/model";
import { fixtures } from "../rule/test-rules";
import { loadDraft } from "../state/draft";
import { session } from "../state/session";
import { trial } from "../state/trial";
import { json, refused } from "../test-server";
import {
  button,
  fail,
  freshTab,
  jsonBox,
  openApp,
  promptBox,
  reply,
  RULE,
  storedOut,
  view,
} from "./test-app";

const AI = "POST /v2/ai-generate";
const VALIDATE = "POST /v2/rules/validate";
const generated = (rule: unknown) => () =>
  reply({ valid: true, rule, explanation: null, attempts: 1, errors: [] });
const write = (text: string) => fireEvent.change(jsonBox(), { target: { value: text } });
const heading = () => screen.getByRole("heading", { level: 1 }).textContent;

beforeEach(freshTab);

describe("the sentence box", () => {
  test("generates a rule from a sentence, and undo takes it back", async () => {
    const { user, bodyOf } = await openApp("#/rules/new", { [AI]: generated(RULE) });
    await user.type(promptBox(), "too hot{Enter}");
    await screen.findByText(/Here is your rule/);
    expect(bodyOf("POST", "/v2/ai-generate")).toEqual({ text: "too hot", lang: "en" });
    expect(loadDraft()).toEqual(RULE);
    expect(screen.getByDisplayValue("temperature")).toBeTruthy();
    await user.click(button("Undo the change of the assistant"));
    expect(loadDraft()).toBeNull();
    await user.click(button("Redo"));
    expect(loadDraft()).toEqual(RULE);
  });

  test("says what to do with a rule that is too large for the assistant", async () => {
    const { user } = await openApp("#/rules/hot", { [AI]: () => fail(413, "rule_too_large") });
    await screen.findByDisplayValue("Too hot");
    await user.type(promptBox(), "make it critical{Enter}");
    expect(await screen.findByText(/too large for the assistant/)).toBeTruthy();
  });

  test("changes the current rule, with every digit of it", async () => {
    const big = { ...RULE, cooldown_ms: parseJson("9007199254740993") };
    const { user, sent } = await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => reply(storedOut(big)),
      [AI]: generated({ ...RULE, severity: "critical" }),
    });
    await screen.findByDisplayValue("Too hot");
    await user.type(promptBox(), "make it critical");
    await user.click(button("Change"));
    await screen.findByText(/The rule is changed/);
    expect(sent("POST", "/v2/ai-generate")[0]!.body).toBe(
      `{"text":"make it critical","lang":"en","rule":${toJson(big)}}`,
    );
    expect(loadDraft()?.severity).toBe("critical");
  });

  test("a stored rule keeps its id when the assistant gives another one", async () => {
    const { user } = await openApp("#/rules/hot", {
      [AI]: generated({ ...RULE, id: "hotter", severity: "critical" }),
    });
    await screen.findByDisplayValue("Too hot");
    await user.type(promptBox(), "x{Enter}");
    await screen.findByText(/the rule keeps its own/);
    expect(loadDraft()).toEqual({ ...RULE, severity: "critical" });
  });

  test.each([
    ["no valid rule", () => json({ valid: false, rule: null, errors: ["bad"], attempts: 3 }), /yours is as it was/],
    ["a rule that is none", generated({ id: "x" }), /yours is as it was/],
    ["an error of the service", () => fail(502, "ai_provider_error"), /AI service did not answer/],
    ["a rule with problems", () => fail(422, "invalid_rule"), /Solve the problems/],
    ["no answer", () => new TypeError("gone"), /The server does not answer\.Your rule is/],
    ["a refused token", refused, /does not accept the token/],
  ])("%s leaves the draft as it was", async (_, answer, message) => {
    const { user } = await openApp("#/rules/hot", { [AI]: answer });
    const name = await screen.findByDisplayValue("Too hot");
    await user.type(name, "!");
    await user.type(promptBox(), "change it{Enter}");
    await waitFor(() => expect(document.querySelector(".prompt")!.textContent).toMatch(message));
    expect(loadDraft()).toEqual({ ...RULE, name: "Too hot!" });
    expect(promptBox()).toHaveProperty("value", "change it");
  });

  test("without an AI service it says how to get one, and the rest works", async () => {
    const { user } = await openApp("#/rules/new", { [AI]: () => fail(503, "ai_not_configured") });
    await user.type(promptBox(), "x{Enter}");
    expect(await screen.findByText(/PATTERNSTUDIO_API_AI_PROVIDER=gemini/)).toBeTruthy();
    await user.click(await screen.findByRole("button", { name: /High temperature/ }));
    expect(loadDraft()?.id).toBe("high-temperature");
  });

  test("a cancelled generation changes nothing, also when the answer comes later", async () => {
    let answer = (_: Response) => {};
    const { user, sent } = await openApp("#/rules/hot", {
      [AI]: () => new Promise((resolve) => (answer = resolve)),
    });
    await screen.findByDisplayValue("Too hot");
    await user.type(promptBox(), "x{Enter}");
    await user.click(await screen.findByRole("button", { name: "Cancel" }));
    expect(sent("POST", "/v2/ai-generate")[0]!.signal?.aborted).toBe(true);
    await act(async () => answer(generated({ ...RULE, name: "Late" })()));
    expect(loadDraft()).toEqual(RULE);
    expect(button("Change").getAttribute("aria-disabled")).toBeNull();
  });
});

describe("the views", () => {
  test("a block edit shows in the JSON, and JSON shows in the blocks", async () => {
    const { user } = await openApp("#/rules/hot");
    const value = await screen.findByDisplayValue("80");
    await user.clear(value);
    await user.type(value, "85.50");
    await user.click(view("JSON"));
    expect(jsonBox().value).toContain('"value": 85.50');
    write(jsonBox().value.replace("85.50", "12345678901234567890"));
    await user.click(view("Blocks"));
    expect(screen.getByDisplayValue("12345678901234567890")).toBeTruthy();
    await user.click(view("Diagram"));
    await user.click(button(/temperature > 12345678901234567890/));
    expect((document.activeElement as HTMLElement).dataset.path).toBe("pattern");
  });

  test("JSON with an error keeps the text and the draft, and holds back saving", async () => {
    const { user } = await openApp("#/rules/hot");
    await screen.findByDisplayValue("Too hot");
    await user.click(view("JSON"));
    write('{"ir_version": 3,');
    expect(jsonBox().value).toBe('{"ir_version": 3,');
    expect(screen.getByRole("alert").textContent).toContain("not JSON yet");
    expect(loadDraft()).toEqual(RULE);
    expect(button("Save and activate")).toHaveProperty("disabled", true);
    await user.click(view("Blocks"));
    expect(screen.getByText(/what you wrote there is not in the rule/)).toBeTruthy();
    await user.click(view("JSON"));
    expect(jsonBox().value).toBe('{"ir_version": 3,');
    await user.click(button("Discard this text"));
    expect(jsonBox().value).toBe(toJson(RULE, 2));
  });

  test("the text a user formats stays as written", async () => {
    const { user } = await openApp("#/rules/hot");
    await screen.findByDisplayValue("Too hot");
    await user.click(view("JSON"));
    const compact = toJson({ ...RULE, name: "Other" });
    write(compact);
    expect(jsonBox().value).toBe(compact);
    expect(loadDraft()?.name).toBe("Other");
  });

  test("the id of a stored rule cannot change", async () => {
    const { user } = await openApp("#/rules/hot");
    expect(await screen.findByDisplayValue("hot")).toHaveProperty("readOnly", true);
    await user.click(view("JSON"));
    write(toJson({ ...RULE, id: "cold" }));
    expect(screen.getByRole("alert").textContent).toContain("keeps its id: hot");
    expect(loadDraft()?.id).toBe("hot");
  });

  test("a rule that only the server can read is offered as the server reads it", async () => {
    const { user } = await openApp("#/rules/new", {
      [VALIDATE]: () => reply({ valid: true, rule: RULE, errors: [], warnings: [] }),
    });
    await user.click(button(/Empty rule/));
    await user.click(view("JSON"));
    write('{"ir_version":2,"id":"hot","name":"Hot","enabled":"true","pattern":{"kind":"event"}}');
    await user.click(await screen.findByRole("button", { name: /as the server reads it/ }));
    expect(loadDraft()).toEqual(RULE);
  });

  test("names with markup are text", async () => {
    const name = "<img src=x onerror=alert(1)>";
    const { user, container } = await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => reply(storedOut({ ...RULE, name, tags: [name] })),
      "POST /v2/explain": () => json({ summary: `Raises \`${name}\``, steps: [], notes: [name] }),
    });
    await screen.findByDisplayValue(name);
    expect(heading()).toBe(name);
    await waitFor(() => expect(screen.getAllByText(name).length).toBeGreaterThan(2));
    await user.click(view("Diagram"));
    expect(container.querySelectorAll("img")).toHaveLength(1); // the logo
  });

  test("until and greedy are shown and cannot be edited", async () => {
    await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => reply(storedOut({ ...fixtures().sequence!, id: "hot" })),
    });
    const part = (await screen.findByText(/Stops repeating when/)).closest<HTMLElement>(".fixed-part")!;
    expect(part.textContent).toContain("as few events as possible");
    expect(part.querySelector("input, select")).toBeNull();
    expect(within(part).getByRole("button", { name: "Edit in JSON" })).toBeTruthy();
  });
});

describe("validation", () => {
  test("shows each problem with its place and leads to the block", async () => {
    const path = "pattern.event.where.cmp.value";
    const { user, sent } = await openApp("#/rules/hot", {
      [VALIDATE]: () =>
        json({
          valid: false,
          rule: null,
          errors: [
            { path, message: "is wrong <b>" },
            { path: "$", message: "a trailing 'not' step requires within_ms" },
          ],
          warnings: [],
        }),
    });
    expect(await screen.findByText("is wrong <b>")).toBeTruthy();
    expect(screen.getByText(path)).toBeTruthy();
    expect(screen.getByText(/the sequence needs a time limit/)).toBeTruthy();
    expect(sent("POST", "/v2/explain")).toHaveLength(0);
    await user.click(button("Show"));
    const block = document.activeElement as HTMLElement;
    expect(block.dataset.path).toBe("pattern.where");
    expect(block.dataset.problem).toBe("true");
  });

  test("one request for many quick changes", async () => {
    const { user, sent } = await openApp("#/rules/hot");
    await user.type(await screen.findByDisplayValue("Too hot"), " today");
    await screen.findByText("Raises an alert");
    const names = sent("POST", "/v2/rules/validate").map((c) => (parseJson(c.body!) as { name: string }).name);
    expect(names.at(-1)).toBe("Too hot today");
    expect(names.length).toBeLessThan(3);
  });

  test("a field without a name is pointed out", async () => {
    const { user } = await openApp("#/rules/new");
    await user.click(button(/Empty rule/));
    await user.type(screen.getByRole("textbox", { name: "Name" }), "A");
    await user.click(button("Add a condition"));
    expect(await screen.findByText(/name of the field is missing/)).toBeTruthy();
    expect(await screen.findByText("Valid, with warnings")).toBeTruthy();
  });

  test("a server that is gone does not cause a loop, and the check comes back with it", async () => {
    let up = true;
    const { sent } = await openApp("#/rules/hot", {
      [VALIDATE]: (c) =>
        up ? reply({ valid: true, rule: parseJson(c.body!), errors: [], warnings: [] }) : new TypeError("x"),
    });
    fireEvent.change(await screen.findByDisplayValue("Too hot"), { target: { value: "Hotter" } });
    up = false;
    await screen.findByText("Could not be checked");
    const count = sent("POST", "/v2/rules/validate").length;
    await act(() => new Promise((r) => setTimeout(r, 1200)));
    expect(sent("POST", "/v2/rules/validate")).toHaveLength(count);
    up = true;
    act(() => session.online(true));
    await screen.findByText("Valid");
    expect(loadDraft()?.name).toBe("Hotter");
  });
});

describe("saving", () => {
  test("creates a rule, then updates it, and says when nothing changed", async () => {
    let version = 0;
    let stored = "";
    const save = (body: string) => {
      if (body !== stored) version++;
      stored = body;
      return reply(storedOut(parseJson(body), version, 1000 + version));
    };
    const { user, sent } = await openApp("#/rules/new", {
      "POST /v2/rules": (c) => save(c.body!),
      "PUT /v2/rules/oven-too-hot": (c) => save(c.body!),
      "GET /v2/rules/oven-too-hot": () => reply(storedOut(parseJson(stored), version, 1000 + version)),
    });
    await user.click(button(/Empty rule/));
    await user.click(button("Save and activate"));
    expect(screen.getByText("Give the rule a name.")).toBeTruthy();
    expect(sent("POST", "/v2/rules")).toHaveLength(0);

    await user.type(screen.getByRole("textbox", { name: "Name" }), "Oven too hot");
    await user.click(button("Save and activate"));
    await screen.findByText(/Saved as version 1/);
    expect(window.location.hash).toBe("#/rules/oven-too-hot");
    expect(screen.queryByText("Not saved")).toBeNull();
    expect(screen.queryByRole("dialog")).toBeNull();

    await user.click(button("Save and activate"));
    await screen.findByText(/still version 1/);
    await user.click(screen.getByRole("radio", { name: "Critical" }));
    expect(screen.getByText("Not saved")).toBeTruthy();
    await user.click(button("Save and activate"));
    await screen.findByText(/Saved as version 2/);
    expect(sent("POST", "/v2/rules")).toHaveLength(1);
    expect(sent("PUT", "/v2/rules/oven-too-hot")).toHaveLength(2);
  });

  test.each(Object.entries(fixtures()))("%s is saved as it was opened", async (id, rule) => {
    const path = `/v2/rules/${encodeURIComponent(id)}`;
    const text = toJson({ ...rule, id });
    const { user, sent } = await openApp(`#/rules/${encodeURIComponent(id)}`, {
      [`GET ${path}`]: () => reply(storedOut(parseJson(text))),
      [`PUT ${path}`]: () => reply(storedOut(parseJson(text))),
    });
    const save = await screen.findByRole("button", { name: /^Save/ });
    await user.click(view("Diagram"));
    await user.click(view("JSON"));
    await user.click(view("Blocks"));
    await user.click(save);
    await screen.findByText(/Nothing has changed/);
    expect(sent("PUT", path)[0]!.body).toBe(text);
  });

  test("a refused rule stays in the editor with a reason", async () => {
    const { user } = await openApp("#/rules/hot", { "PUT /v2/rules/hot": () => fail(409, "rule_exists") });
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.click(button("Save and activate"));
    await screen.findByText(/already has this name/);
    expect(loadDraft()?.name).toBe("Too hot!");
    expect(screen.getByText("Not saved")).toBeTruthy();
  });

  test("a save without an answer does not claim either way, and keeps the changes", async () => {
    const { user } = await openApp("#/rules/hot", { "PUT /v2/rules/hot": () => new TypeError("gone") });
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.click(button("Save and activate"));
    await screen.findByText(/the rule may not be saved/);
    expect(loadDraft()?.name).toBe("Too hot!");
  });

  test("a new rule that is stored but not activated is updated from then on", async () => {
    const { user, sent } = await openApp("#/rules/new", {
      "POST /v2/rules": () => fail(502, "deploy_failed", { rule_id: "hot", saved: true, version: 1 }),
      "PUT /v2/rules/hot": () => reply(storedOut(RULE)),
      [AI]: generated(RULE),
    });
    await user.type(promptBox(), "x{Enter}");
    await screen.findByDisplayValue("Too hot");
    await user.click(button("Save and activate"));
    await screen.findByText(/could not be activated/);
    expect(window.location.hash).toBe("#/rules/hot");
    await user.click(button("Save and activate"));
    await waitFor(() => expect(sent("PUT", "/v2/rules/hot")).toHaveLength(1));
  });

  /** A new rule whose first save has no answer yet, seen again after a visit to the Test page. */
  async function savingNew() {
    let answer = (_: Response) => {};
    const app = await openApp("#/rules/new", {
      "POST /v2/rules": () => new Promise((resolve) => (answer = resolve)),
      [AI]: generated({ ...RULE, id: "other", name: "Other" }),
    });
    await app.user.click(await screen.findByRole("button", { name: /High temperature/ }));
    const sentRule = loadDraft()!;
    await app.user.click(button("Save and activate"));
    const late = () => act(async () => answer(reply(storedOut(sentRule))));
    const comeBack = async () => {
      await app.user.click(screen.getAllByRole("link", { name: "Test" })[1]!);
      await screen.findByRole("heading", { level: 1, name: "Test" });
      act(() => {
        window.location.hash = "#/rules/new";
      });
      await screen.findByRole("heading", { name: "What to detect" });
    };
    return { ...app, sentRule, late, comeBack };
  }

  test("the late answer to a save does not give its id to another new rule", async () => {
    const { user, late, comeBack, sent } = await savingNew();
    expect(button("Start over")).toHaveProperty("disabled", true);
    await comeBack();
    await user.click(button("Start over"));
    await user.click(button(/Empty rule/));
    await user.type(screen.getByRole("textbox", { name: "Name" }), "Second");
    await late();
    expect(loadDraft()).toMatchObject({ id: "second", name: "Second" });
    await user.click(button("Save and activate"));
    expect(sent("POST", "/v2/rules")).toHaveLength(2);
    expect(sent("PUT", "/v2/rules/high-temperature")).toHaveLength(0);
  });

  test.each(["the assistant", "JSON"])("nor to one that %s put in its place", async (by) => {
    const { user, late, comeBack } = await savingNew();
    await comeBack();
    if (by === "JSON") {
      await user.click(view("JSON"));
      write(toJson({ ...RULE, id: "other", name: "Other" }));
    } else {
      await user.type(promptBox(), "x{Enter}");
      await screen.findByDisplayValue("Other");
    }
    await late();
    expect(loadDraft()?.id).toBe("other");
    expect(window.location.hash).toBe("#/rules/new");
  });

  test("the late answer still counts for the same rule", async () => {
    const { user, late, comeBack, sentRule } = await savingNew();
    await comeBack();
    await user.type(screen.getByRole("textbox", { name: "Name" }), "!");
    await late();
    expect(document.activeElement).toBe(screen.getByRole("textbox", { name: "Name" }));
    expect(window.location.hash).toBe(`#/rules/${sentRule.id}`);
    expect(loadDraft()).toEqual({ ...sentRule, name: `${sentRule.name}!` });
  });

  test("a change made while the rule is saved is not lost", async () => {
    let answer = (_: Response) => {};
    const { user } = await openApp("#/rules/hot", {
      "PUT /v2/rules/hot": () => new Promise((resolve) => (answer = resolve)),
    });
    const name = await screen.findByDisplayValue("Too hot");
    await user.type(name, "!");
    await user.click(button("Save and activate"));
    await user.type(name, "?");
    await act(async () => answer(reply(storedOut({ ...RULE, name: "Too hot!" }, 2, 2000))));
    await screen.findByText(/Saved as version 2/);
    expect(loadDraft()?.name).toBe("Too hot!?");
    expect(screen.getByText("Not saved")).toBeTruthy();
  });
});

describe("the draft", () => {
  test("a new token loads the rule again and leaves the draft", async () => {
    const { user, sent } = await openApp("#/rules/hot");
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    act(() => session.accept("other"));
    await waitFor(() => expect(sent("GET", "/v2/rules/hot")).toHaveLength(2));
    await act(() => new Promise((r) => setTimeout(r, 20)));
    expect(loadDraft()?.name).toBe("Too hot!");
  });

  test("a newer rule on the server is offered, not taken", async () => {
    let updated = 1000;
    const { user } = await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => reply(storedOut({ ...RULE, enabled: updated === 1000 }, 1, updated)),
    });
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    updated = 2000;
    act(() => session.accept("other"));
    await screen.findByText(/has changed on the server since you opened it: it was switched off,/);
    expect(loadDraft()?.name).toBe("Too hot!");
    await user.click(button("Load the newer one"));
    await user.click(await screen.findByRole("button", { name: "Keep editing" }));
    expect(loadDraft()?.name).toBe("Too hot!");
    await user.click(button("Load the newer one"));
    await user.click(await screen.findByRole("button", { name: "Discard the changes" }));
    expect(loadDraft()).toEqual({ ...RULE, enabled: false });
  });

  /** Someone else changes the rule while it is open; the first save finds out. */
  async function conflicting() {
    let theirs = storedOut(RULE);
    const app = await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => reply(theirs),
      "PUT /v2/rules/hot": ({ path, body }) => {
        const { version, updated_at_ms } = theirs;
        if (!path.endsWith(`?expected_version=${version}&expected_updated_at_ms=${updated_at_ms}`)) {
          return fail(409, "version_conflict", { version, updated_at_ms });
        }
        theirs = storedOut(parseJson(body!), version + 1, updated_at_ms + 1000);
        return reply(theirs);
      },
    });
    await app.user.type(await screen.findByDisplayValue("Too hot"), " mine");
    const change = (name: string) => {
      theirs = storedOut({ ...RULE, name }, theirs.version + 1, theirs.updated_at_ms + 1000);
    };
    change("Too hot theirs");
    await app.user.click(button("Save and activate"));
    await screen.findByText(/^Not saved: the rule has changed on the server/);
    expect(loadDraft()?.name).toBe("Too hot mine");
    return { ...app, change, server: () => theirs };
  }

  test("a save does not win over a change made meanwhile, and the user can load that", async () => {
    const { user, server } = await conflicting();
    await user.click(button("Load the newer one"));
    await user.click(await screen.findByRole("button", { name: "Discard the changes" }));
    expect(loadDraft()?.name).toBe("Too hot theirs");
    await user.type(screen.getByRole("textbox", { name: "Name" }), "!");
    await user.click(button("Save and activate"));
    await screen.findByText(/Saved as version 3/);
    expect(server().rule).toMatchObject({ name: "Too hot theirs!" });
  });

  test("a save that finds the rule switched off says so, and not the version that the user has", async () => {
    let now = storedOut(RULE);
    const { user } = await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => reply(now),
      "PUT /v2/rules/hot": () => fail(409, "version_conflict", { version: 1, updated_at_ms: 2000 }),
    });
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    now = storedOut({ ...RULE, enabled: false }, 1, 2000);
    await user.click(button("Save and activate"));
    const notice = await screen.findByText(/^Not saved: the rule has changed on the server/);
    expect(notice.textContent).toMatch(/it was switched off,/);
    expect(notice.textContent).not.toMatch(/version 1/);
  });

  test("or overwrite it, but not one that it has not seen", async () => {
    const { user, change, server } = await conflicting();
    change("Too hot again");
    await user.click(button("Save mine in its place"));
    await screen.findByText(/it is version 3 now/);
    expect(server().rule).toMatchObject({ name: "Too hot again" });
    await user.click(button("Save mine in its place"));
    await screen.findByText(/Saved as version 4/);
    expect(screen.queryByText(/has changed on the server/)).toBeNull();
    expect(server().rule).toMatchObject({ name: "Too hot mine" });
  });

  test("leaving with changes asks first", async () => {
    const { user } = await openApp("#/rules/hot");
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.click(screen.getByRole("link", { name: "Alerts" }));
    const dialog = within(await screen.findByRole("dialog", { name: "Leave without saving?" }));
    expect(window.location.hash).toBe("#/rules/hot");
    await user.click(dialog.getByRole("button", { name: "Keep editing" }));
    expect(loadDraft()?.name).toBe("Too hot!");
    await user.click(screen.getByRole("link", { name: "Alerts" }));
    await user.click(await screen.findByRole("button", { name: "Discard the changes" }));
    await screen.findByRole("heading", { level: 1, name: "Alerts" });
    expect(loadDraft()).toBeNull();
  });

  test.each([1, 0])("Test takes the rule in the editor, not the one chosen before (link %i)", async (link) => {
    const { user, sent, bodyOf } = await openApp("#/rules/hot", {
      "GET /v2/rules": () => json(toJson({ rules: [storedOut(RULE), storedOut({ ...RULE, id: "b", name: "B" })] })),
      "POST /v2/dry-run": () =>
        json({ matches: [], event_errors: [], stats: { events_processed: 1, events_rejected: 0, matches: 0 } }),
    });
    await screen.findByDisplayValue("Too hot");
    act(() => trial.change({ ruleId: "b" }));
    await user.click(screen.getByRole("link", { name: "Rules" }));
    await user.click(await screen.findByRole("link", { name: "Too hot" }));
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.click(screen.getAllByRole("link", { name: "Test" })[link]!);
    const chosen = (await screen.findByRole("combobox", { name: "Rule" })) as HTMLSelectElement;
    expect(chosen.selectedOptions[0]!.textContent).toBe("In the editor, not saved: Too hot!");
    await user.click(button("Load an example"));
    await user.click(button("Run the test"));
    await screen.findByText(/raises no alert/);
    expect(sent("POST", "/v2/dry-run")).toHaveLength(1);
    expect(bodyOf("POST", "/v2/dry-run")).toMatchObject({ rule: { name: "Too hot!" } });
  });

  test("Test leads to a number that is not finished", async () => {
    const { user } = await openApp("#/rules/hot");
    const value = await screen.findByDisplayValue("80");
    await user.clear(value);
    await user.type(value, "12x");
    await user.click(screen.getAllByRole("link", { name: "Test" })[1]!);
    expect(window.location.hash).toBe("#/rules/hot");
    expect(document.activeElement).toBe(screen.getByDisplayValue("12x"));
  });

  test("a sentence that is not sent stays during a visit to another page", async () => {
    const { user } = await openApp("#/rules/hot");
    await screen.findByDisplayValue("Too hot");
    await user.type(promptBox(), "make it critical");
    await user.click(screen.getAllByRole("link", { name: "Test" })[1]!);
    await screen.findByRole("heading", { level: 1, name: "Test" });
    act(() => {
      window.location.hash = "#/rules/hot";
    });
    await screen.findByDisplayValue("Too hot");
    expect((promptBox() as HTMLTextAreaElement).value).toBe("make it critical");
    act(() => {
      window.location.hash = "#/rules/new"; // it was for the other rule
    });
    await screen.findByRole("heading", { level: 1, name: "New rule" });
    expect((promptBox() as HTMLTextAreaElement).value).toBe("");
  });

  test("starting over empties the sentence box too", async () => {
    const { user } = await openApp("#/rules/hot");
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.type(promptBox(), "make it critical");
    await user.click(button("Back to the saved rule"));
    expect((promptBox() as HTMLTextAreaElement).value).toBe("");
  });

  test("goes to the test page and comes back without a question", async () => {
    const { user } = await openApp("#/rules/hot");
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.click(screen.getAllByRole("link", { name: "Test" })[1]!);
    await screen.findByRole("heading", { level: 1, name: "Test" });
    expect(loadDraft()?.name).toBe("Too hot!");
    act(() => {
      window.location.hash = "#/rules/other";
    });
    await screen.findByRole("heading", { name: /“Too hot!” has changes/ });
    expect(loadDraft()?.name).toBe("Too hot!");
    await user.click(screen.getByRole("link", { name: "Go on with it" }));
    expect(await screen.findByDisplayValue("Too hot!")).toBeTruthy();
  });

  test("survives a reload", async () => {
    const first = await openApp("#/rules/hot");
    await first.user.type(await screen.findByDisplayValue("Too hot"), "!");
    first.unmount();
    const { draft } = await import("../state/draft");
    draft.reset(); // reads the storage, as a new page does
    await openApp("#/rules/hot", { "GET /v2/rules/hot": () => new TypeError("gone") });
    expect(screen.getByDisplayValue("Too hot!")).toBeTruthy();
  });

  test("an unchanged copy cannot be edited before the server says that it is the last one", async () => {
    const first = await openApp("#/rules/hot");
    await screen.findByDisplayValue("Too hot");
    first.unmount();
    let answer = (_: Response) => {};
    await openApp("#/rules/hot", { "GET /v2/rules/hot": () => new Promise((resolve) => (answer = resolve)) });
    expect(screen.queryByDisplayValue("Too hot")).toBeNull();
    await act(async () => answer(reply(storedOut({ ...RULE, name: "Newer" }, 2, 2000))));
    expect(await screen.findByDisplayValue("Newer")).toBeTruthy();
  });

  test("a rule too deep for the blocks comes back as JSON", async () => {
    let where: Predicate = { kind: "cmp", field: "a", op: "==", value: 1 };
    for (let i = 0; i < 70; i++) where = { kind: "not", item: where };
    const deep = setAt(RULE, ["pattern", "where"], where);
    const { draft } = await import("../state/draft");
    draft.change({ rule: deep });
    draft.reset();
    expect(draft.get()).toMatchObject({ rule: null, text: toJson(deep, 2) });
  });

  test.each(["{", "[]", '{"base":null,"rule":{"id":1},"text":null}', '{"base":{},"rule":null,"text":"x"}'])(
    "damaged storage %s is ignored",
    async (text) => {
      sessionStorage.setItem("ps.draft", text);
      const { draft } = await import("../state/draft");
      draft.reset();
      expect(draft.get()).toMatchObject({ base: null, rule: null, text: null });
    },
  );

  test("start over goes back to the stored rule or to the beginning", async () => {
    const { user } = await openApp("#/rules/hot");
    await user.type(await screen.findByDisplayValue("Too hot"), "!");
    await user.click(button("Back to the saved rule"));
    expect(loadDraft()).toEqual(RULE);
    await user.click(button("Bring back what was here"));
    expect(loadDraft()?.name).toBe("Too hot!");
  });

  test("a stored rule that this release refuses opens as JSON", async () => {
    const old = { ...RULE, severity: "high" };
    const last = { version: 3, created_at_ms: 1, note: "", rule: old, invalid: "why" };
    await openApp("#/rules/hot", {
      "GET /v2/rules/hot": () => fail(409, "stored_rule_invalid", { reason: "why" }),
      "GET /v2/rules/hot/versions?limit=1": () => json({ versions: [last], next_before: null }),
      [VALIDATE]: () =>
        json({ valid: false, rule: null, errors: [{ path: "severity", message: "not a severity" }], warnings: [] }),
    });
    expect(await screen.findByText(/parts that the blocks cannot show/)).toBeTruthy();
    expect(await screen.findByText("not a severity")).toBeTruthy();
    fireEvent.click(button("Open the JSON"));
    expect(jsonBox().value).toBe(toJson(old, 2));
    write(toJson(RULE));
    expect(loadDraft()).toEqual(RULE);
  });
});

test("an empty rule is not a change", async () => {
  const { user } = await openApp("#/rules/new");
  await user.click(button(/Empty rule/));
  expect(loadDraft()).toEqual(newRule());
  await user.click(screen.getByRole("link", { name: "Alerts" }));
  await screen.findByRole("heading", { level: 1, name: "Alerts" });
});
