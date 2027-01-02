"""``/v2/rules`` CRUD, enable/disable and version history."""

from __future__ import annotations

from typing import Annotated, Any, Literal, NotRequired, TypedDict, cast
from urllib.parse import quote

from fastapi import APIRouter, Body, Query, Request, Response
from fastapi import Path as PathParam
from pydantic import BaseModel, ConfigDict

from patternstudio.api.backend import Routes
from patternstudio.api.changes import Change, Done
from patternstudio.api.context import (
    ApiContext,
    config_read,
    ensure_route_topic,
    ensure_runnable,
    log,
    position_headers,
    store_errors,
)
from patternstudio.api.errors import ApiError
from patternstudio.api.messages import lang_of, translate
from patternstudio.api.schemas import (
    RuleChangeOut,
    RuleId,
    RuleOut,
    StoredRuleOut,
    VersionOut,
    ensure_within_cap,
    parse_rule_body,
    stored_out,
    with_upgrade,
)
from patternstudio.api.store import (
    InvalidVersion,
    RuleExists,
    RuleNotFound,
    RuleStore,
    RuleVersion,
    StoredRule,
    UnreadableRule,
)
from patternstudio.explain import Explanation, Lang, explain
from patternstudio.ir.models import Rule


class RuleListOut(TypedDict):
    rules: list[StoredRuleOut]
    next_after: str | None


class VersionListOut(TypedDict):
    versions: list[VersionOut]
    next_before: int | None


class ExplainOut(TypedDict):
    summary: str
    steps: list[str]
    notes: list[str]
    upgraded_from: NotRequired[int]


class ExplainBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rule: Any
    lang: Literal["en", "es"] = "en"


def _explain_out(e: Explanation) -> ExplainOut:
    return {"summary": e.summary, "steps": list(e.steps), "notes": list(e.notes)}


Payload = Annotated[Any, Body()]
MAX_VERSION_NO = 2_147_483_647
MAX_VERSION_PAGE = 100
_INT64 = 2**63 - 1
VersionNo = Annotated[int, PathParam(ge=1, le=MAX_VERSION_NO)]


def _version_out(v: RuleVersion | InvalidVersion, lang: Lang) -> VersionOut:
    return {
        "version": v.version,
        "created_at_ms": v.created_at_ms,
        "note": v.note,
        "rule": v.document if isinstance(v, InvalidVersion) else v.rule.model_dump(mode="json"),
        "invalid": translate(v.reason, lang) if isinstance(v, InvalidVersion) else None,
    }


def _changed(
    done: Done[tuple[StoredRule, bool]], response: Response, upgraded: int | None = None
) -> RuleChangeOut:
    """The answer of a rule change. ``rules_position`` can be compared with
    ``patternstudio_rule_feed_position`` of the workers; ``None`` when nothing was written to the
    rules topic, or without one. ``routed``: whether routers copy the events of the rule (R28).
    ``upgraded``: see :func:`with_upgrade`."""
    response.headers.update(position_headers(done))
    stored, routed = done.value
    out = cast(
        RuleChangeOut,
        {**stored_out(stored), "rules_position": done.rules_position, "routed": routed},
    )
    return with_upgrade(out, upgraded)


def build_rules_router(ctx: ApiContext) -> APIRouter:
    router = APIRouter(prefix="/v2", tags=["rules"])
    reads = [config_read(ctx)]

    def _limit(rules: RuleStore) -> None:
        if rules.count() >= ctx.settings.max_rules:
            raise ApiError(
                409, "rule_limit", f"at most {ctx.settings.max_rules} rules can be stored"
            )

    def _before_create(rule: Rule) -> None:
        """The checks of the change, once before a routed topic is made for it, so that a
        change that they refuse makes none (security review of 3.0, I2). The change checks again,
        on the state that it finds."""
        if not rule.enabled or not isinstance(ctx.backend, Routes):
            return
        with store_errors():
            _limit(ctx.store)
            try:
                ctx.store.stamp(rule.id)
            except RuleNotFound:
                return
            raise RuleExists("rule id or name already exists")

    @router.post("/rules", status_code=201, response_model=RuleChangeOut)
    def create_rule(payload: Payload, response: Response) -> RuleChangeOut:
        """Store a rule of format 3, or of format 2, which is upgraded: the answer then says
        ``"upgraded_from": 2``."""
        rule, upgraded = parse_rule_body(payload, ctx.settings)
        if rule.enabled:
            ensure_runnable(ctx, rule)
        _before_create(rule)
        ensure_route_topic(ctx, rule)

        def work(change: Change) -> tuple[StoredRule, bool]:
            with store_errors():
                _limit(change.rules)
                stored = change.rules.create(rule)
            return change.publish(stored), change.routed(stored.rule.id)

        done = ctx.changes.run(work)
        response.headers["Location"] = f"/v2/rules/{quote(rule.id, safe='')}"
        return _changed(done, response, upgraded)

    @router.get("/rules", response_model=RuleListOut, dependencies=reads)
    def list_rules(
        request: Request,
        enabled: bool | None = None,
        tag: Annotated[str | None, Query(max_length=128)] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
        after: Annotated[str | None, Query(max_length=128)] = None,
    ) -> RuleListOut:
        """The stored rules by id. ``invalid`` says why this release refuses a rule that an older
        one stored; it does not run and must be replaced or deleted."""
        with store_errors():
            items = ctx.store.list(enabled=enabled, tag=tag, limit=limit, after=after)
        more = len(items) == limit
        return {
            "rules": [stored_out(s, lang_of(request)) for s in items],
            "next_after": items[-1].rule_id if more and items else None,
        }

    @router.post("/explain", response_model=ExplainOut)
    def explain_payload(body: ExplainBody) -> ExplainOut:
        """Read-only: parses like validate (same hardening), never stores or deploys."""
        rule, upgraded = parse_rule_body(body.rule, ctx.settings)
        return with_upgrade(_explain_out(explain(rule, body.lang)), upgraded)

    @router.get("/rules/{rule_id}/explain", response_model=ExplainOut, dependencies=reads)
    def explain_stored(
        rule_id: RuleId, lang: Annotated[Literal["en", "es"], Query()] = "en"
    ) -> ExplainOut:
        with store_errors():
            stored = ctx.store.get(rule_id)
        return _explain_out(explain(stored.rule, lang))

    @router.get("/rules/{rule_id}", response_model=RuleOut, dependencies=reads)
    def get_rule(rule_id: RuleId) -> RuleOut:
        """The stored rule. ``overflow``: how often a step of it went over its
        ``max_run_events``, which dropped the open sequence, and when last (R26)."""
        with store_errors():
            stored = stored_out(ctx.store.get(rule_id))
        count, last_ms = 0, None
        counts = ctx.incident_counts
        if counts is not None:
            try:
                count, last_ms = counts(rule_id, "overflow")
            except Exception as exc:  # noqa: BLE001 - the rule is still shown
                log.error("overflow count of rule unavailable: %s", type(exc).__name__)
        return {**stored, "overflow": {"count": count, "last_ms": last_ms}}

    def _ensure_unchanged(
        rules: RuleStore, rule: Rule, version: int | None, updated_at_ms: int | None
    ) -> None:
        """409 when the stored rule is not the one that the client started from."""
        now = rules.stamp(rule.id)
        if version in (None, now[0]) and updated_at_ms in (None, now[1]):
            return
        try:
            # as text, like the store: for Python the values true, 1 and 1.0 are equal
            if rules.get(rule.id).rule.model_dump_json() == rule.model_dump_json():
                return  # the change is there already: the answer to an earlier try was lost
        except UnreadableRule:
            pass
        raise ApiError(
            409,
            "version_conflict",
            "the stored rule has changed since the given version",
            {"version": now[0], "updated_at_ms": now[1]},
        )

    @router.put("/rules/{rule_id}", response_model=RuleChangeOut)
    def replace_rule(
        rule_id: RuleId,
        payload: Payload,
        response: Response,
        expected_version: Annotated[int | None, Query(ge=1, le=MAX_VERSION_NO)] = None,
        expected_updated_at_ms: Annotated[int | None, Query(ge=0, le=_INT64)] = None,
    ) -> RuleChangeOut:
        """Replace the rule. With ``expected_version`` or ``expected_updated_at_ms``, as read from
        the stored rule, only if it has not changed since: else 409 ``version_conflict``. A body
        of format 2 is upgraded, as on create."""
        rule, upgraded = parse_rule_body(payload, ctx.settings)
        if rule.id != rule_id:
            raise ApiError(422, "id_mismatch", "rule id in the body must equal the path id")
        if rule.enabled:
            ensure_runnable(ctx, rule)
        expected = expected_version is not None or expected_updated_at_ms is not None
        if rule.enabled and isinstance(ctx.backend, Routes):
            with store_errors():  # before a routed topic is made, as on create
                if expected:
                    _ensure_unchanged(ctx.store, rule, expected_version, expected_updated_at_ms)
                else:
                    ctx.store.stamp(rule.id)  # 404 for a rule that does not exist
        ensure_route_topic(ctx, rule)

        def work(change: Change) -> tuple[StoredRule, bool]:
            with store_errors():
                if expected:
                    _ensure_unchanged(change.rules, rule, expected_version, expected_updated_at_ms)
                stored = change.rules.replace(rule)
            return change.publish(stored), change.routed(stored.rule.id)

        return _changed(ctx.changes.run(work), response, upgraded)

    @router.delete("/rules/{rule_id}", status_code=204, response_class=Response)
    def delete_rule(rule_id: RuleId) -> Response:
        """Delete the rule. After a 502 the rule is gone from the store but its removal from
        the runtime is still pending: the same DELETE tries again, and so does every startup."""

        def work(change: Change) -> None:
            with store_errors():
                try:
                    change.rules.delete(rule_id)
                except RuleNotFound:
                    if rule_id not in change.rules.pending_removals():
                        raise
            try:
                change.unpublish(rule_id)
            except Exception as exc:  # noqa: BLE001 - see publish(): rule is already deleted
                log.error("deployer remove failed for deleted rule: %s", type(exc).__name__)
                raise ApiError(
                    502,
                    "deploy_failed",
                    "the rule was deleted but removing it from the runtime failed",
                    {
                        "rule_id": rule_id,
                        "deleted": True,
                        "note": "the runtime may still hold the rule; repeat the DELETE to "
                        "retry (the next startup retries too)",
                    },
                ) from None

        done = ctx.changes.run(work)
        return Response(status_code=204, headers=position_headers(done))

    def _set_enabled(rule_id: str, enabled: bool, response: Response) -> RuleChangeOut:
        if enabled:
            _route_topic_of_stored(rule_id)

        def work(change: Change) -> tuple[StoredRule, bool]:
            with store_errors():
                rule = change.rules.get(rule_id).rule  # an unreadable one: refused before the write
            if enabled:
                ensure_runnable(ctx, rule)
            with store_errors():
                stored = change.rules.set_enabled(rule_id, enabled)
            return change.publish(stored), change.routed(stored.rule.id)

        return _changed(ctx.changes.run(work), response)

    @router.post("/rules/{rule_id}/enable", response_model=RuleChangeOut)
    def enable_rule(rule_id: RuleId, response: Response) -> RuleChangeOut:
        return _set_enabled(rule_id, True, response)

    @router.post("/rules/{rule_id}/disable", response_model=RuleChangeOut)
    def disable_rule(rule_id: RuleId, response: Response) -> RuleChangeOut:
        return _set_enabled(rule_id, False, response)

    @router.get("/rules/{rule_id}/versions", response_model=VersionListOut, dependencies=reads)
    def list_versions(
        request: Request,
        rule_id: RuleId,
        limit: Annotated[int, Query(ge=1, le=MAX_VERSION_PAGE)] = 20,
        before: Annotated[int | None, Query(ge=1, le=MAX_VERSION_NO)] = None,
    ) -> VersionListOut:
        """The stored versions, newest first. ``next_before`` is the ``before`` of the next page.

        Only the newest versions of a rule are kept (``MAX_RULE_VERSIONS`` of the deployment)."""
        with store_errors():
            found = ctx.store.versions(rule_id, limit=limit + 1, before=before)
        page = found[-limit:][::-1]
        return {
            "versions": [_version_out(v, lang_of(request)) for v in page],
            "next_before": page[-1].version if len(found) > limit else None,
        }

    @router.get(
        "/rules/{rule_id}/versions/{version}", response_model=VersionOut, dependencies=reads
    )
    def get_version(rule_id: RuleId, version: VersionNo, request: Request) -> VersionOut:
        with store_errors():
            return _version_out(ctx.store.get_version(rule_id, version), lang_of(request))

    def _route_topic_of_stored(rule_id: str, version: int | None = None) -> None:
        """The routed topic of a stored rule that a change enables, made before the change, which
        decides on the state that it finds. Nothing for a rule that cannot be read or run: the
        change answers why."""
        if not isinstance(ctx.backend, Routes):
            return
        try:
            rule = ctx.store.get(rule_id).rule
            enabled = rule.enabled if version is not None else True
            if version is not None:
                rule = ctx.store.get_version(rule_id, version).rule
            rule = rule.model_copy(update={"enabled": enabled})
            if enabled:
                ensure_runnable(ctx, rule)
        except Exception:  # noqa: BLE001 - see above
            return
        ensure_route_topic(ctx, rule)

    @router.post("/rules/{rule_id}/versions/{version}/restore", response_model=RuleChangeOut)
    def restore_version(rule_id: RuleId, version: VersionNo, response: Response) -> RuleChangeOut:
        _route_topic_of_stored(rule_id, version)

        def work(change: Change) -> tuple[StoredRule, bool]:
            with store_errors():
                old = change.rules.get_version(rule_id, version)
                enabled = change.rules.is_enabled(rule_id)  # the current rule may be unreadable
            # restore the rule body only: the current enabled flag is kept
            rule = old.rule.model_copy(update={"enabled": enabled}, deep=True)
            ensure_within_cap(rule, ctx.settings)
            if rule.enabled:
                ensure_runnable(ctx, rule)
            with store_errors():
                stored = change.rules.replace(rule, note=f"restore of version {version}")
            return change.publish(stored), change.routed(stored.rule.id)

        return _changed(ctx.changes.run(work), response)

    return router
