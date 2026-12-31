"""Build per-channel OpenAPI documents from an application's registered routes."""

from collections.abc import Mapping, Sequence
from typing import Any

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute, iter_route_contexts

from foundation.http.responses.doc_text import FOUNDATION_DOC_TEXT

# Private app.state attribute owned by this module; read only through channel_openapi.
_CACHE_ATTRIBUTE = "foundation_channel_openapi"
# Schema keys whose string values are documentation text eligible for translation.
_TRANSLATED_KEYS = frozenset({"title", "description"})
# Security requirements that allow anonymous callers (none, or the empty alternative).
_ANONYMOUS_SECURITY: tuple[list[Any], ...] = ([], [{}])


def channel_openapi(
    app: FastAPI,
    *,
    prefix: str,
    title: str,
    text: Mapping[str, str] | None = None,
    tag_groups: Sequence[tuple[str, Sequence[str]]] | None = None,
    access_badges: tuple[Mapping[str, str], Mapping[str, str]] | None = None,
    featured_tags: Sequence[tuple[str, str, Sequence[str]]] | None = None,
) -> dict[str, Any]:
    """Return the contract for API routes whose path starts with prefix.

    Only models referenced by those routes are included and tags are sorted, so
    each caller channel (for example admin or public) gets an independent
    document. The app version is reused. Results are cached per app and
    (prefix, title, text); callers must treat the returned mapping as read-only.
    Generation reads route declarations only and never runs the lifespan.
    Included routers are expanded with FastAPI's iter_route_contexts, the same
    traversal get_openapi uses, so verify this adapter when upgrading FastAPI.

    text translates foundation's English documentation defaults
    (foundation.http.responses.doc_text): every title or description equal to
    a key is replaced by its value. Keys outside FOUNDATION_DOC_TEXT raise
    ValueError, so a translation never silently goes stale.

    tag_groups, given as ordered (group name, tag names) pairs, orders the tag
    list by group and adds the x-tagGroups extension for two-level navigation.
    Every operation tag must belong to exactly one group and every listed tag
    must be used, otherwise ValueError is raised: an ungrouped tag would be
    hidden by renderers that honour x-tagGroups.

    access_badges, given as (anonymous badge, protected badge), adds one x-badges
    entry to every operation: the first when its security allows anonymous
    callers, the second otherwise, so access is visible without encoding it in
    tag names. Each badge needs a nonempty "name"; other keys (for example
    "color") are passed through.

    featured_tags, given as (tag name, description, operation ids), adds that
    tag in front of the listed operations' own tags so key operations (for
    example login) also appear in a prominent section; the description is put
    on the tag object. Unknown operation ids and tags that already exist on
    operations raise ValueError. Featured tags take part in tag_groups like any
    other tag.
    """
    translation = dict(text or {})
    unknown = set(translation) - FOUNDATION_DOC_TEXT
    if unknown:
        raise ValueError(
            f"Unknown foundation documentation text: {len(unknown)} key(s)"
        )
    if not all(isinstance(value, str) and value for value in translation.values()):
        raise ValueError("Documentation translations must be nonempty strings")
    cache: dict[tuple[Any, ...], dict[str, Any]] | None = getattr(
        app.state, _CACHE_ATTRIBUTE, None
    )
    if cache is None:
        cache = {}
        setattr(app.state, _CACHE_ATTRIBUTE, cache)
    groups = tuple((name, tuple(tags)) for name, tags in tag_groups or ())
    badges = None
    if access_badges is not None:
        badges = tuple(dict(badge) for badge in access_badges)
        if len(badges) != 2 or not all(
            isinstance(badge.get("name"), str) and badge["name"] for badge in badges
        ):
            raise ValueError("access_badges needs two badges with nonempty names")
    badge_key = tuple(frozenset(badge.items()) for badge in badges) if badges else None
    featured = tuple(
        (name, description, tuple(operation_ids))
        for name, description, operation_ids in featured_tags or ()
    )
    if not all(name and description and ids for name, description, ids in featured):
        raise ValueError("Featured tags need a name, description and operations")
    key = (
        prefix,
        title,
        frozenset(translation.items()),
        groups,
        badge_key,
        featured,
    )
    if key not in cache:
        routes = [
            context
            for context in iter_route_contexts(app.routes)
            if isinstance(context.original_route, APIRoute)
            and (context.path or "").startswith(prefix)
        ]
        schema = get_openapi(title=title, version=app.version, routes=routes)
        descriptions = _feature_operations(schema, featured)
        tags = {
            tag
            for operations in schema.get("paths", {}).values()
            for operation in operations.values()
            for tag in operation.get("tags", [])
        }
        if groups:
            ordered = _group_tags(tags, groups)
            schema["x-tagGroups"] = [
                {"name": name, "tags": list(members)} for name, members in groups
            ]
        else:
            ordered = sorted(tags)
        schema["tags"] = [
            {
                "name": tag,
                **({"description": descriptions[tag]} if tag in descriptions else {}),
            }
            for tag in ordered
        ]
        if badges is not None:
            anonymous, protected = badges
            for operations in schema.get("paths", {}).values():
                for operation in operations.values():
                    public = operation.get("security", []) in _ANONYMOUS_SECURITY
                    operation["x-badges"] = [dict(anonymous if public else protected)]
        if translation:
            _translate(schema, translation)
        cache[key] = schema
    return cache[key]


def _feature_operations(
    schema: dict[str, Any], featured: tuple[tuple[str, str, tuple[str, ...]], ...]
) -> dict[str, str]:
    """Prepend featured tags to their operations and return tag descriptions."""
    if not featured:
        return {}
    operations = {
        operation.get("operationId"): operation
        for path in schema.get("paths", {}).values()
        for operation in path.values()
    }
    existing = {
        tag for operation in operations.values() for tag in operation.get("tags", [])
    }
    names = [name for name, _, _ in featured]
    if len(names) != len(set(names)) or existing & set(names):
        raise ValueError("Featured tag names must be unique and unused by operations")
    for name, _, operation_ids in featured:
        missing = [item for item in operation_ids if item not in operations]
        if missing:
            raise ValueError(f"Featured operations not found: {missing}")
        for operation_id in operation_ids:
            operation = operations[operation_id]
            operation["tags"] = [name, *operation.get("tags", [])]
    return {name: description for name, description, _ in featured}


def _group_tags(
    tags: set[str], groups: tuple[tuple[str, tuple[str, ...]], ...]
) -> list[str]:
    """Return tags in group order after checking the grouping covers them exactly once."""
    ordered = [tag for _, members in groups for tag in members]
    if len(ordered) != len(set(ordered)):
        raise ValueError("A tag must belong to exactly one group")
    if not all(name and members for name, members in groups):
        raise ValueError("Tag groups need a name and at least one tag")
    ungrouped = tags - set(ordered)
    if ungrouped:
        raise ValueError(f"Operation tags missing from tag groups: {sorted(ungrouped)}")
    unused = set(ordered) - tags
    if unused:
        raise ValueError(f"Tag groups list unused tags: {sorted(unused)}")
    return ordered


def _translate(node: Any, translation: Mapping[str, str]) -> None:
    """Replace translated titles and descriptions in place, at any depth."""
    if isinstance(node, dict):
        for name, value in node.items():
            if name in _TRANSLATED_KEYS and isinstance(value, str):
                node[name] = translation.get(value, value)
            else:
                _translate(value, translation)
    elif isinstance(node, list):
        for item in node:
            _translate(item, translation)
