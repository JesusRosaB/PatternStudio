import { act, renderHook, waitFor } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { session } from "../state/session";
import { json, refused, stubServer, type Reply } from "../test-server";
import { useLoad } from "./useLoad";

beforeEach(() => {
  sessionStorage.clear();
  session.reset();
});
const settle = () => act(() => new Promise((r) => setTimeout(r, 20)));

test("loads again when the server came back before the error was shown", async () => {
  const calls = stubServer((_, n): Reply => {
    if (n > 1) return json({ n });
    // another request is answered right after this one failed
    queueMicrotask(() => queueMicrotask(() => session.online(true)));
    return new TypeError("failed");
  });
  const { result } = renderHook(() => useLoad("/v2/rules"));
  await waitFor(() => expect(result.current.data).toEqual({ n: 2 }));
  expect(result.current.error).toBeNull();
  await settle();
  expect(calls).toHaveLength(2);
});

test("does not ask a server that is gone again and again", async () => {
  const calls = stubServer(() => new TypeError("failed"));
  const { result } = renderHook(() => useLoad("/v2/rules"));
  await settle();
  expect(calls).toHaveLength(1);
  expect(result.current).toMatchObject({ loading: false, error: { code: "network" } });
  act(() => session.online(true));
  await settle();
  expect(calls).toHaveLength(2);
});

test("loads again when the refused token works again", async () => {
  session.accept("t");
  const calls = stubServer((_, n) => (n === 1 ? refused() : json({ n })));
  const { result } = renderHook(() => useLoad("/v2/rules"));
  await settle();
  expect(calls).toHaveLength(1);
  expect(result.current.error?.status).toBe(401);
  act(() => session.granted("t"));
  await settle();
  expect(result.current).toMatchObject({ data: { n: 2 }, error: null });
  expect(calls).toHaveLength(2);
});
