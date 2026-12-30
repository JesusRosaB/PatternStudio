import { connect, expect, open, test } from "./console";

const OVEN = "/v2/rules/oven-too-hot";

test("a stored rule that is saved as it was gets no new version", async ({ page, demo, client }) => {
  const before = await (await client.get(OVEN)).text();
  await open(page, demo);
  await page.getByRole("link", { name: "Oven too hot" }).click();
  await page.getByRole("button", { name: "Save and activate" }).click();
  await expect(page.getByText("Nothing has changed: it is still version 1.")).toBeVisible();
  expect(await (await client.get(OVEN)).text()).toBe(before);
});

test("what the blocks do not edit and the digits of large numbers stay", async ({ page, demo, client }) => {
  const rule = {
    ir_version: 2,
    id: "exact",
    name: "Exact",
    pattern: {
      kind: "sequence",
      steps: [
        {
          event: { kind: "event", stream: "s", alias: "a", where: { kind: "cmp", field: "n", op: "==", value: "BIG" } },
          quantifier: { min: 2, max: 4, greedy: false, until: { kind: "cmp", field: "end", op: "==", value: true } },
        },
        { event: { kind: "event", stream: "s" }, contiguity: "strict" },
      ],
      within_ms: 60000,
    },
  };
  const created = await client.post("/v2/rules", {
    headers: { "Content-Type": "application/json" },
    data: Buffer.from(JSON.stringify(rule).replace('"BIG"', "9007199254740993")),
  });
  expect(created.status()).toBe(201);
  const pattern = async () => /"pattern":.*?"within_ms":60000/.exec(await (await client.get("/v2/rules/exact")).text())![0];
  const before = await pattern();
  expect(before).toContain("9007199254740993");

  await open(page, demo, "/rules/exact");
  await page.getByLabel("Name", { exact: true }).fill("Another name");
  await page.getByRole("button", { name: "Save and activate" }).click();
  await expect(page.getByText("Saved as version 2.")).toBeVisible();
  expect(await pattern()).toBe(before);
});

test.describe("with somebody else", () => {
  test.use({ allowed: async ({}, use) => use([/Failed to load resource: .* 409 /]) });

  test("a rule that has changed on the server is not overwritten in silence", async ({ page, demo, client }) => {
    await open(page, demo, "/rules/oven-too-hot");
    await page.getByLabel("Name", { exact: true }).fill("Mine");
    const { rule } = await (await client.get(OVEN)).json();
    expect((await client.put(OVEN, { data: { ...rule, name: "Theirs" } })).ok()).toBe(true);

    await page.getByRole("button", { name: "Save and activate" }).click();
    await expect(page.getByText("Not saved: the rule has changed on the server")).toBeVisible();
    expect((await (await client.get(OVEN)).json()).rule.name).toBe("Theirs");
    await page.getByRole("button", { name: "Save mine in its place" }).click();
    await expect(page.getByText("Saved as version 3.")).toBeVisible();
    expect((await (await client.get(OVEN)).json()).rule.name).toBe("Mine");
  });
});

test("a failed generation leaves the rule as it was", async ({ page, demo }) => {
  await open(page, demo, "/rules/oven-too-hot");
  await page.getByRole("textbox", { name: "What should change?" }).fill("nonsense");
  await page.getByRole("button", { name: "Change", exact: true }).click();
  await expect(page.getByText("The assistant found no valid rule for this change")).toBeVisible();
  await expect(page.getByLabel("Name", { exact: true })).toHaveValue("Oven too hot");
  await expect(page.getByText("Not saved", { exact: true })).toBeHidden();
});

test.describe("when the server goes away", () => {
  // what the browsers say of a request that gets no answer: Chromium, and then WebKit, whose
  // words differ between systems
  const noAnswer = [
    /ERR_(CONNECTION|INCOMPLETE|EMPTY|NETWORK|SOCKET)/,
    /Could not connect to (server|127\.0\.0\.1)/,
    /Send failed since rewinding of the data stream failed/,
  ];
  test.use({ allowed: async ({}, use) => use(noAnswer) });

  test("the changes stay, and are saved when it is back", async ({ page, demo }) => {
    await open(page, demo, "/rules/new");
    await page.getByRole("button", { name: /^High temperature/ }).click();
    await page.getByLabel("Name", { exact: true }).fill("Kept");
    await demo.stop();
    await page.getByRole("button", { name: "Save and activate" }).click();
    await expect(page.getByText("The server did not answer, so the rule may not be saved.")).toBeVisible();

    let requests = 0;
    page.on("request", () => requests++);
    await page.waitForTimeout(3000);
    expect(requests).toBeLessThanOrEqual(2); // it asks again every ten seconds

    await demo.start();
    await page.getByRole("button", { name: "Try again" }).first().click();
    await expect(page.getByText("The server does not answer. What you wrote stays in this page.")).toBeHidden();
    await expect(page.getByLabel("Name", { exact: true })).toHaveValue("Kept");
    await page.getByRole("button", { name: "Save and activate" }).click();
    await expect(page.getByText("Saved as version 1.")).toBeVisible();
  });
});

test("a token that stops working keeps the changes", async ({ page, demo }) => {
  await open(page, demo, "/rules/new");
  await page.getByRole("button", { name: /^High temperature/ }).click();
  // The editor checks a change a moment later. Those checks must be answered before the token
  // stops working: one answered after the unroute below would close the dialog again.
  const checked = (path: string) =>
    page.waitForResponse(
      (r) => new URL(r.url()).pathname === path && (r.request().postData() ?? "").includes('"Kept"'),
    );
  await Promise.all([
    checked("/v2/rules/validate"),
    checked("/v2/explain"),
    page.getByLabel("Name", { exact: true }).fill("Kept"),
  ]);
  // every request is refused, as with a real token that stops working: an answer to another one
  // would close the dialog again
  await page.route("**/v2/**", (route) =>
    route.fulfill({ status: 401, json: { error: { code: "unauthorized", message: "", details: null } } }),
  );
  await page.getByRole("button", { name: "Save and activate" }).click();
  await expect(page.getByRole("dialog")).toBeVisible(); // the request has had its 401
  await page.unroute("**/v2/**");
  await connect(page);
  await expect(page.getByLabel("Name", { exact: true })).toHaveValue("Kept");
  await page.getByRole("button", { name: "Save and activate" }).click();
  await expect(page.getByText("Saved as version 1.")).toBeVisible();
});

test("Test in the editor takes the rule as it is there, not one tried before", async ({ page, demo }) => {
  await open(page, demo);
  await page.getByRole("button", { name: "Test Order without payment" }).click();
  await expect(page.getByLabel("Rule", { exact: true })).toHaveValue("order-without-payment");
  await page.locator("nav").getByRole("link", { name: "Rules" }).click();
  await page.getByRole("link", { name: "Oven too hot" }).click();
  await page.getByLabel("Name", { exact: true }).fill("Oven EDITED");
  await page.locator("main").getByRole("link", { name: "Test" }).click();
  await expect(page.getByLabel("Rule", { exact: true }).locator("option:checked")).toHaveText(
    "In the editor, not saved: Oven EDITED",
  );
});
