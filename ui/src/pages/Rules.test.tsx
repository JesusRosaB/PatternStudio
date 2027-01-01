import { screen, waitFor, within } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { button, fail, freshTab, openApp, reply, RULE, type Routes, storedOut } from "../editor/test-app";
import { draft } from "../state/draft";

beforeEach(freshTab);

const FIRST = "/v2/rules?limit=100";
const named = (id: string, name: string, more = {}) => storedOut({ ...RULE, id, name, ...more });
const two = [named("cold", "Too cold", { tags: ["winter"], enabled: false }), storedOut(RULE)];
const list = (rules: unknown[], next_after: string | null = null) => () => reply({ rules, next_after });
const open = (routes: Routes = {}) => openApp("#/rules", { [`GET ${FIRST}`]: list(two), ...routes });
const row = async (name: string) => within((await screen.findByRole("link", { name })).closest("li")!);

test("no rules: the page leads to the editor", async () => {
  const { user } = await openApp("#/rules", { [`GET ${FIRST}`]: list([]) });
  await screen.findByText("There are no rules yet");
  await user.click(screen.getByRole("link", { name: "Create the first rule" }));
  await screen.findByText("What do you want to detect?");
});

test("shows what each rule does, how serious it is and whether it is active", async () => {
  await open();
  const hot = await row("Too hot");
  expect(hot.getByText(/temperature > 80/)).toBeTruthy();
  expect(hot.getByText("Warning")).toBeTruthy();
  expect(hot.getByRole("switch", { name: "Active: Too hot" })).toHaveProperty("checked", true);
  const cold = await row("Too cold");
  expect(cold.getByText("winter")).toBeTruthy();
  expect(cold.getByRole("switch")).toHaveProperty("checked", false);
  expect(screen.getByRole("link", { name: "Too hot" }).getAttribute("href")).toBe("#/rules/hot");
});

test("search looks at names, ids, descriptions and tags, also in pages not loaded yet", async () => {
  const { user, sent } = await open({
    [`GET ${FIRST}`]: list(two, "hot"),
    [`GET ${FIRST}&after=hot`]: list([named("z:1", "Night door", { description: "Someone comes in" })]),
  });
  await row("Too hot");
  const box = screen.getByRole("searchbox", { name: "Search the rules" });
  await user.type(box, "WINTER");
  await waitFor(() => expect(screen.queryByRole("link", { name: "Too hot" })).toBeNull());
  await row("Too cold");
  await user.clear(box);
  await user.type(box, "comes in");
  await row("Night door");
  expect(sent("GET", `${FIRST}&after=hot`)).toHaveLength(1);
  await user.clear(box);
  await user.type(box, "nothing like it");
  await screen.findByText("No rule has “nothing like it”");
  await user.click(button("Clear the search"));
  await row("Too hot");
});

test("a search goes on after an error, with other words or when the server is back", async () => {
  let answer: () => Response | Error = () => fail(500, "store_corrupt");
  const { user } = await open({
    [`GET ${FIRST}`]: list(two, "hot"),
    [`GET ${FIRST}&after=hot`]: () => answer(),
  });
  await row("Too hot");
  const box = screen.getByRole("searchbox", { name: "Search the rules" });
  await user.type(box, "n");
  await screen.findByText("store_corrupt message");
  answer = () => new TypeError("offline");
  await user.type(box, "i");
  await screen.findByText(/server does not answer/);
  answer = list([named("z", "Night door")]);
  await user.click(button("Try again"));
  await row("Night door");
});

test("more pages on request", async () => {
  const { user } = await open({
    [`GET ${FIRST}`]: list(two, "hot"),
    [`GET ${FIRST}&after=hot`]: list([named("z", "Last one")]),
  });
  await row("Too hot");
  expect(screen.queryByRole("link", { name: "Last one" })).toBeNull();
  await user.click(button("Show more rules"));
  await row("Last one");
  expect(screen.queryByRole("button", { name: "Show more rules" })).toBeNull();
});

test("switches a rule off and on; a refusal is explained and changes nothing", async () => {
  const { user, sent } = await open({
    "POST /v2/rules/hot/disable": () => reply(storedOut({ ...RULE, enabled: false })),
    "POST /v2/rules/hot/enable": () => fail(422, "regex_unsupported"),
  });
  const hot = await row("Too hot");
  await user.click(hot.getByRole("switch"));
  await waitFor(() => expect(hot.getByRole("switch")).toHaveProperty("checked", false));
  await user.click(hot.getByRole("switch"));
  expect((await hot.findByRole("alert")).textContent).toContain("regular expression");
  expect(hot.getByRole("switch")).toHaveProperty("checked", false);
  expect(sent("POST", "/v2/rules/hot/disable")).toHaveLength(1);
});

test("a change that is saved but not applied shows the state the server has", async () => {
  const failed = { ...storedOut({ ...RULE, enabled: false }), deploy_status: "failed", deploy_error: "no broker" };
  const { user } = await open({
    "POST /v2/rules/hot/disable": () => fail(502, "deploy_failed", { saved: true }),
    "GET /v2/rules/hot": () => reply(failed),
  });
  const hot = await row("Too hot");
  await user.click(hot.getByRole("switch"));
  await hot.findByText("Not activated");
  expect(hot.getByRole("switch")).toHaveProperty("checked", false);
});

test("deletes only after a question, whose safe answer has the focus", async () => {
  const { user, sent } = await open({ "DELETE /v2/rules/hot": () => new Response(null, { status: 204 }) });
  const hot = await row("Too hot");
  await user.click(hot.getByRole("button", { name: "Delete Too hot" }));
  let dialog = within(screen.getByRole("dialog", { name: "Delete “Too hot”?" }));
  expect(document.activeElement).toBe(dialog.getByRole("button", { name: "Cancel" }));
  await user.keyboard("{Enter}");
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(sent("DELETE", "/v2/rules/hot")).toHaveLength(0);

  await user.click(hot.getByRole("button", { name: "Delete Too hot" }));
  dialog = within(screen.getByRole("dialog"));
  await user.click(dialog.getByRole("button", { name: "Delete" }));
  await screen.findByText("“Too hot” is deleted.");
  expect(screen.queryByRole("link", { name: "Too hot" })).toBeNull();
  expect(document.activeElement).not.toBe(document.body);
});

test("a deletion that the runtime did not follow can be finished", async () => {
  let tries = 0;
  const { user } = await open({
    "DELETE /v2/rules/hot": () =>
      ++tries === 1 ? fail(502, "deploy_failed", { deleted: true }) : new Response(null, { status: 204 }),
  });
  await user.click((await row("Too hot")).getByRole("button", { name: "Delete Too hot" }));
  await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Delete" }));
  await screen.findByText(/may still be using it/);
  expect(screen.queryByRole("link", { name: "Too hot" })).toBeNull();
  await user.click(button("Finish the deletion"));
  await screen.findByText("“Too hot” is deleted.");
});

test("the outcome of one deletion does not hide that of another", async () => {
  const { user } = await open({
    "DELETE /v2/rules/hot": () => fail(502, "deploy_failed", { deleted: true }),
    "DELETE /v2/rules/cold": () => new Response(null, { status: 204 }),
  });
  for (const name of ["Too hot", "Too cold"]) {
    await user.click((await row(name)).getByRole("button", { name: `Delete ${name}` }));
    await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Delete" }));
    await screen.findByText(new RegExp(`“${name}” is deleted`));
  }
  expect(screen.getByText(/“Too hot” is deleted, but/)).toBeTruthy();
  expect(button("Finish the deletion")).toBeTruthy();
});

test("unsaved changes of a deleted rule become a new rule", async () => {
  const { user } = await open({ "DELETE /v2/rules/hot": () => new Response(null, { status: 204 }) });
  draft.open("hot", storedOut(RULE));
  draft.change({ rule: { ...RULE, name: "Hotter" } });
  await user.click((await row("Too hot")).getByRole("button", { name: "Delete Too hot" }));
  const dialog = within(screen.getByRole("dialog"));
  expect(dialog.getByText(/stay in the editor/)).toBeTruthy();
  await user.click(dialog.getByRole("button", { name: "Delete" }));
  await screen.findByText("“Too hot” is deleted.");
  expect(draft.get().base).toBeNull();
  expect(draft.get().rule?.name).toBe("Hotter");
});

test("a rule that the server refuses says why, cannot be switched on and can be repaired", async () => {
  const bad = { ...storedOut({ ...RULE, pattern: { kind: "old" } }), invalid: "unknown kind <b>old</b>" };
  await open({ [`GET ${FIRST}`]: list([bad]) });
  const hot = await row("Too hot");
  expect(hot.getByText("Does not run")).toBeTruthy();
  expect(hot.getByText("Reason: unknown kind <b>old</b>")).toBeTruthy();
  expect(hot.getByRole("switch")).toHaveProperty("disabled", true);
  expect(hot.getByRole("button", { name: "Versions of Too hot" })).toBeTruthy();
});

const version = (n: number, note = "", more = {}) => ({
  version: n, created_at_ms: 1_700_000_000_000 + n, note, rule: { ...RULE, ...more }, invalid: null,
});

test("version history: older pages, and restoring one", async () => {
  let restored = false;
  const { user, sent } = await open({
    "GET /v2/rules/hot/versions?limit=20": () =>
      reply({ versions: [...(restored ? [version(4, "restore of version 1")] : []), version(3), version(2)], next_before: 2 }),
    "GET /v2/rules/hot/versions?limit=20&before=2": () =>
      reply({ versions: [version(1, "", { name: "Old name" })], next_before: null }),
    "POST /v2/rules/hot/versions/1/restore": () => {
      restored = true;
      return reply(storedOut({ ...RULE, name: "Old name" }, 4));
    },
  });
  await user.click((await row("Too hot")).getByRole("button", { name: "Versions of Too hot" }));
  const dialog = within(screen.getByRole("dialog", { name: "Versions of “Too hot”" }));
  await dialog.findByText("Version 3");
  expect(dialog.getByText("Current")).toBeTruthy();
  expect(dialog.queryByRole("button", { name: "Restore version 3" })).toBeNull();
  await user.click(dialog.getByRole("button", { name: "Show older versions" }));
  await user.click(await dialog.findByRole("button", { name: "Restore version 1" }));
  const question = within(screen.getByRole("dialog", { name: "Restore version 1?" }));
  expect(document.activeElement).toBe(question.getByRole("button", { name: "Cancel" }));
  expect(sent("POST", "/v2/rules/hot/versions/1/restore")).toHaveLength(0);
  await user.click(question.getByRole("button", { name: "Restore" }));
  await dialog.findByText("Version 1 is back, as version 4.");
  await dialog.findByText("Restored from version 1");
  await user.click(dialog.getByRole("button", { name: "Close" }));
  await row("Old name");
});

test("after a restore the old version is not the current one, even if the list does not load again", async () => {
  let restored = false;
  const { user } = await open({
    "GET /v2/rules/hot/versions?limit=20": () =>
      restored ? fail(500, "store_corrupt") : reply({ versions: [version(1, "", { name: "Old name" })], next_before: null }),
    "GET /v2/rules/hot": () => reply(storedOut(RULE, 1)),
    "POST /v2/rules/hot/versions/1/restore": () => {
      restored = true;
      return reply(storedOut({ ...RULE, name: "Old name" }, 3));
    },
    [`GET ${FIRST}`]: list([storedOut(RULE, 2)]),
  });
  await user.click((await row("Too hot")).getByRole("button", { name: "Versions of Too hot" }));
  const dialog = within(screen.getByRole("dialog", { name: "Versions of “Too hot”" }));
  await dialog.findByText("Version 1");
  expect(dialog.queryByText("Current")).toBeNull(); // version 2 is
  await user.click(dialog.getByRole("button", { name: "Restore version 1" }));
  await user.click(within(screen.getByRole("dialog", { name: "Restore version 1?" })).getByRole("button", { name: "Restore" }));
  await dialog.findByText("Version 1 is back, as version 3.");
  await dialog.findByText("store_corrupt message");
  expect(dialog.queryByText("Current")).toBeNull();
});

test("an error of the list can be tried again", async () => {
  let tries = 0;
  const { user } = await open({ [`GET ${FIRST}`]: () => (++tries < 2 ? fail(500, "store_corrupt") : reply({ rules: two, next_after: null })) });
  await screen.findByText("store_corrupt message");
  expect(screen.queryByText("There are no rules yet")).toBeNull();
  await user.click(button("Try again"));
  await row("Too hot");
});

test("goes to the test page with the rule", async () => {
  const { user } = await open({ "GET /v2/rules?limit=1000": list(two) });
  await user.click((await row("Too cold")).getByRole("button", { name: "Test Too cold" }));
  const select = await screen.findByRole("combobox", { name: "Rule" });
  await waitFor(() => expect((select as HTMLSelectElement).selectedOptions[0]?.textContent).toBe("Too cold"));
});
