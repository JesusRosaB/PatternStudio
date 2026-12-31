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

/** For a request: the server writes its messages in this language. */
export const currentLang = (): Lang => store.get();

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

/** The parts of the console where the same error needs other words */
export type Area = "rules" | "test" | "webhooks";

/** What to tell the user about a failed request. The API writes its own in the language of the request. */
export function errorText(t: T, error: { code: string; message: string }, area?: Area): string {
  for (const key of [`${area}.error.${error.code}`, `error.${error.code}`]) {
    if (Object.hasOwn(en, key)) return t(key as MessageKey, { message: error.message });
  }
  return error.message;
}

const LOCALES: Record<Lang, string> = { en: "en-US", es: "es-ES" };
export const formatNumber = (lang: Lang, n: number): string => n.toLocaleString(LOCALES[lang]);

const dates = Object.fromEntries(
  Object.entries(LOCALES).map(([lang, locale]) => [
    lang,
    new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeStyle: "medium", hour12: false }),
  ]),
) as Record<Lang, Intl.DateTimeFormat>;

/** A time in milliseconds as date and time of this computer; the number itself if it is no date. */
export function formatTime(lang: Lang, ms: unknown): string {
  const date = new Date(Number(String(ms)));
  return Number.isNaN(date.getTime()) ? String(ms) : dates[lang].format(date);
}
