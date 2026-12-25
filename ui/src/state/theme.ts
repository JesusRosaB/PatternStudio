import { createStore, readStorage, useStore, writeStorage } from "./store";

export type Theme = "system" | "light" | "dark";
const KEY = "ps.theme";

function stored(): Theme {
  const value = readStorage("localStorage", KEY);
  return value === "light" || value === "dark" ? value : "system";
}

function apply(theme: Theme): void {
  const meta = document.querySelector<HTMLMetaElement>('meta[name="color-scheme"]');
  if (meta) meta.content = theme === "system" ? "light dark" : theme;
}

// `public/theme.js` applied the stored theme before the first paint
const store = createStore<Theme>(stored());

export function setTheme(theme: Theme): void {
  writeStorage("localStorage", KEY, theme === "system" ? null : theme);
  apply(theme);
  store.set(theme);
}

window.addEventListener("storage", (e) => {
  if (e.key !== KEY && e.key !== null) return; // null: everything was cleared
  apply(stored());
  store.set(stored());
});

export const useTheme = (): Theme => useStore(store);
