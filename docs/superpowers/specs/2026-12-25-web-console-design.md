# PatternStudio web console — Design

Status: approved by the owner on 2026-12-25, with refinement: the sentence box can also change the current
rule ("make the limit 5 minutes"), so `/v2/ai-generate` accepts the current rule. Date: 2026-12-25. Applies to branch `v2`.

## Intent

PatternStudio v2 has a REST API but no user interface; `frontend/` talks to the v1 API only. The project
is to be published as a usable tool. A person who does not know the rule format must be able to describe
a situation in plain language, see what was understood, try it, deploy it and watch its alerts. The README
then presents PatternStudio as a tool, with step-by-step use and screenshots of this console.

## Goals
- A visual console for everything a rule author does: generate, inspect, edit, explain, test, deploy, watch.
- Natural language is the main entry. The visual editor and the JSON are two views of the same rule.
- Starts with the server, with no Node.js on the user's machine.
- English and Spanish.
- A README that covers the three modes of use (library, server, Kafka) with copyable steps and screenshots.

## Non-goals and anti-goals
- No free-form drag-and-drop canvas. No metrics dashboard product. No user accounts or roles.
- The console must not offer something the API or engine refuses without saying why.
- No request to any third-party host (no CDN, no web fonts, no analytics).

## Approaches
| Approach | Trade-off |
|---|---|
| Adapt the v1 page | Cheapest. Its fixed forms cannot express composable rules. |
| Plain HTML and JavaScript, no build | No toolchain. A nested rule editor becomes hard to maintain. |
| React single-page app, run on its own server | Rich editor. Users need Node and a second process. |
| **React app, built bundle shipped with the Python package (chosen)** | Rich editor and one command to start. Contributors need Node; the built files are committed. |

The owner left the choice to the builder.

## Design
- Source in `ui/` (React, TypeScript, Vite). Built files in `patternstudio/api/ui/`, committed and included
  in the wheel and the Docker image. CI fails when the committed build differs from a fresh build.
- The API serves the console at `/ui`. Static files are public and hold no data. Every data call needs the
  API token, which the user types in and the browser keeps for the tab session only. Strict
  Content-Security-Policy. A setting turns the console off.
- The console uses only the public `/v2` API. Types are generated from `docs/api/openapi.json`.
- The live alert stream is read with `fetch`, because `EventSource` cannot send the token header.

### Screens
1. **Rules**: list, search, enable, disable, delete, version history and restore, invalid stored rules flagged.
2. **Editor**: a sentence box and templates to start from. Then three synchronised views:
   - **Blocks**: nested blocks for event, sequence, window, all-of, any-of and predicates. Add, remove,
     reorder and nest. Block properties: quantifier, contiguity, negation, time limit, partition, time
     semantics, skip, cooldown, severity.
   - **Diagram**: a read-only flow drawing generated from the rule.
   - **JSON**: editable.
   Server validation and the plain-language explanation stay visible. Actions: test, save and deploy.
3. **Test**: paste or write sample events (or load an example), run a dry-run, see which events matched.
4. **Alerts**: live list, filter by rule and severity, open one to see its events.
5. **Settings and status**: token, language, health, streams and webhooks.

Without an AI provider the sentence box says how to enable it, and the rest works.

### Look
The project logo and its red-to-yellow gradient. Light and dark. Keyboard usable, visible focus,
sufficient contrast. Usable from a narrow laptop screen; phones are not a target.

## Tests
Unit tests for the rule-to-blocks, blocks-to-rule and rule-to-diagram logic (every example and template
rule survives a round trip unchanged). Component tests for the editor. A few browser tests against a real
server with a fake AI provider: create, test, deploy, receive an alert. Python tests for static serving,
headers and the off switch.

## README
English and Spanish. What it is and what it can say, a screenshot, quickstart with the console, then the
library, server and Kafka modes, rules from natural language, configuration, limits, links to the docs.
Screenshots are taken from the running console with example data.

## Calls made after review
- Opening and saving a rule never loses data. Blocks edit the common constructs, including references to
  earlier events, allowed lateness, tags and description. `until` and `greedy` appear as marked read-only
  parts, edited in JSON. A round-trip test covers every construct of the model, not only the examples.
- One release with the whole console.
- PatternStudio's own identity for console and README, not the Hotta brand.
- Tests use a fake AI provider. A final manual check and the screenshots use the real provider with the
  owner's key, read from the environment and never shown.

## Left to the builder
Component library (or none), state handling, diagram drawing technique, exact layout.
