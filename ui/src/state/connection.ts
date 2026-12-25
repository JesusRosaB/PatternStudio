import type { MessageKey } from "../i18n";
import type { Tone } from "../ui";
import type { Session } from "./session";

/** The state of the connection in a word and a colour. */
export function connectionState({ online, access }: Session): { key: MessageKey; tone: Tone } {
  if (!online) return { key: "state.offline", tone: "danger" };
  if (access === "denied") return { key: "state.denied", tone: "warning" };
  if (access === "failed") return { key: "state.failed", tone: "danger" };
  if (access === "granted") return { key: "state.connected", tone: "success" };
  return { key: "state.connecting", tone: "neutral" };
}
