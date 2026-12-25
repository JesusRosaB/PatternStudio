import type { Severity } from "../rule/model";
import type { Tone } from "../ui";

export const severityTone: Record<Severity, Tone> = { info: "info", warning: "warning", critical: "danger" };
