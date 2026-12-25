/** Every text of the console. `{name}` is replaced by a parameter. */
export const en = {
  "app.skip": "Skip to the content",
  "app.nav": "Main",

  "nav.rules": "Rules",
  "nav.test": "Test",
  "nav.alerts": "Alerts",
  "nav.settings": "Settings",

  "page.rule-new": "New rule",
  "page.rule": "Rule {id}",
  "page.soon": "This page is not built yet",
  "page.soon.text": "Until then, everything it will do is available in the API under /v2.",

  "action.cancel": "Cancel",
  "action.close": "Close",
  "action.retry": "Try again",
  "action.enterToken": "Enter token",
  "action.changeToken": "Change token",
  "action.forgetToken": "Forget token",
  "action.connect": "Connect",

  "state.loading": "Loading",
  "state.connected": "Connected",
  "state.connecting": "Connecting",
  "state.denied": "Token needed",
  "state.offline": "No answer",

  "banner.denied": "The server does not accept the token of this tab, or there is none. Nothing you wrote is lost.",
  "banner.offline": "The server does not answer. What you wrote stays in this page.",

  "token.title": "Connect to PatternStudio",
  "token.intro": "Enter one of the API tokens the server was started with.",
  "token.label": "API token",
  "token.hint": "It is kept in this browser tab only, until you close it.",
  "token.where": "The tokens are in the setting PATTERNSTUDIO_API_TOKENS of the server.",
  "token.empty": "Enter a token.",
  "token.characters": "A token has no spaces or special symbols. Check that you copied only the token.",
  "token.refused": "The server does not accept this token.",
  "token.show": "Show token",

  "settings.title": "Settings",
  "settings.intro": "How this browser connects to the server, and how the console looks.",
  "settings.connection": "Connection",
  "settings.connection.token": "The token of this tab works.",
  "settings.connection.open": "This server needs no token.",
  "settings.connection.unknown": "Not checked yet.",
  "settings.connection.denied": "The server does not accept the token, or there is none.",
  "settings.connection.offline": "The server does not answer.",
  "settings.appearance": "Appearance",
  "settings.language": "Language",
  "settings.theme": "Theme",
  "settings.theme.system": "System",
  "settings.theme.light": "Light",
  "settings.theme.dark": "Dark",
  "settings.server": "Server",
  "settings.server.status": "Status",
  "settings.server.version": "Version",

  "error.network": "The server does not answer.",
  "error.unauthorized": "The server does not accept the token.",
  "error.rate_limited": "Too many requests. Wait a moment and try again.",
  "error.bad_response": "The answer of the server could not be read.",
} as const;

export type MessageKey = keyof typeof en;
export type Messages = Record<MessageKey, string>;
