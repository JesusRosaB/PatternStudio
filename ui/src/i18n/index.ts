import { createStore, readStorage, useStore, writeStorage } from "../state/store";
import { en, type MessageKey, type Messages } from "./en";
import { es } from "./es";

export type { MessageKey };
export type Lang = "en" | "es";
export type Params = Record<string, string | number>;
export type T = (key: MessageKey, params?: Params) => string;

const KEY = "ps.lang";
const messages: Record<Lang, Messages> = { en, es };

function initial(): Lang {
  const stored = readStorage("localStorage", KEY);
  if (stored === "en" || stored === "es") return stored;
  return navigator.language.toLowerCase().startsWith("es") ? "es" : "en";
}

const store = createStore<Lang>(initial());

export function setLang(lang: Lang): void {
  writeStorage("localStorage", KEY, lang);
  store.set(lang);
}

export const useLang = (): Lang => useStore(store);

/** For code outside a component; components call `useT`. */
export function translator(lang: Lang): T {
  return (key, params = {}) =>
    messages[lang][key].replace(/\{(\w+)\}/g, (whole, name: string) =>
      String(params[name] ?? whole),
    );
}

const translators: Record<Lang, T> = { en: translator("en"), es: translator("es") };

/** `t(key, params?)`: the same function until the language changes. */
export const useT = (): T => translators[useLang()];

/** What to tell the user about a failed request. Texts of the API itself are in English. */
export function errorText(t: T, error: { code: string; message: string }): string {
  const key = `error.${error.code}`;
  return Object.hasOwn(en, key) ? t(key as MessageKey) : error.message;
}
