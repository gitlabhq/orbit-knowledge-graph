#!/usr/bin/env python3

import argparse
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from urllib.parse import quote


DEFAULT_PROJECT = "gitlab-org/orbit/knowledge-graph"
DEFAULT_REQUIRED_LABELS = ["type::bug"]
DEFAULT_MARKER_LABEL = "built-with-sf"
DEFAULT_EXCLUDED_LABELS = [
    "orbit::monetization",
    "orbit::security",
    "Community contribution",
]
DEFAULT_MAX_AGE_DAYS = 14
DEFAULT_LIMIT = 5
ELIGIBLE_INITIAL_STATUSES = {"", "New"}

LIST_WORK_ITEMS_QUERY = """
query($fullPath: ID!, $labels: [String!], $createdAfter: Time!, $cursor: String) {
  project(fullPath: $fullPath) {
    workItems(
      types: [ISSUE]
      state: opened
      labelName: $labels
      assigneeWildcardId: NONE
      createdAfter: $createdAfter
      first: 100
      after: $cursor
    ) {
      pageInfo {
        hasNextPage
        endCursor
      }
      nodes {
        id
        iid
        title
        createdAt
        webUrl
        author {
          username
        }
        features {
          status {
            status {
              name
            }
          }
          labels {
            labels {
              nodes {
                title
              }
            }
          }
        }
      }
    }
  }
}
"""

CHECK_IN_FACTORY_QUERY = """
query($id: WorkItemID!) {
  workItem(id: $id) {
    features {
      agentPlan {
        softwareFactory {
          inFactory
        }
      }
    }
  }
}
"""

SEND_TO_SOFTWARE_FACTORY_MUTATION = """
mutation($id: WorkItemID!) {
  workItemSendToSoftwareFactory(input: { id: $id }) {
    workItem {
      id
      iid
    }
    errors
  }
}
"""


def parse_iso8601(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_iso8601(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def extract_work_item(node: dict) -> dict:
    features = node.get("features") or {}
    status_feature = features.get("status") or {}
    status_obj = status_feature.get("status") or {}
    labels_feature = features.get("labels") or {}
    labels_conn = labels_feature.get("labels") or {}
    label_nodes = labels_conn.get("nodes") or []
    author = node.get("author") or {}

    return {
        "id": node["id"],
        "iid": str(node["iid"]),
        "title": node["title"],
        "created_at": node["createdAt"],
        "web_url": node["webUrl"],
        "author": author.get("username") or "",
        "status": status_obj.get("name") or "",
        "labels": [entry["title"] for entry in label_nodes],
    }


def evaluate_local_filters(
    item: dict,
    *,
    cutoff: datetime,
    marker_label: str,
    excluded_labels: set[str],
) -> str | None:
    created_at = parse_iso8601(item["created_at"])
    if created_at < cutoff:
        return "older_than_max_age"

    labels = set(item["labels"])
    if marker_label in labels:
        return "already_labeled"

    for label in sorted(excluded_labels):
        if label in labels:
            return f"excluded_label:{label}"

    status = item.get("status") or ""
    if status not in ELIGIBLE_INITIAL_STATUSES:
        return f"status_already_active:{status}"

    return None


class GlabClient:
    def run_glab(self, args: list[str], *, input_data: str | None = None) -> dict:
        result = subprocess.run(
            ["glab", *args],
            check=False,
            capture_output=True,
            text=True,
            input=input_data,
        )
        if result.returncode != 0:
            message = result.stderr.strip() or result.stdout.strip() or "glab command failed"
            raise RuntimeError(message)
        return json.loads(result.stdout)

    def graphql(self, query: str, variables: dict) -> dict:
        filtered_variables = {
            key: value for key, value in variables.items() if value is not None
        }
        request_body = json.dumps({"query": query, "variables": filtered_variables})
        payload = self.run_glab(["api", "graphql", "--input", "-"], input_data=request_body)
        errors = payload.get("errors")
        if errors:
            messages = "; ".join(err.get("message", str(err)) for err in errors)
            raise RuntimeError(f"GraphQL error: {messages}")
        return payload["data"]

    def list_unassigned_issues(
        self,
        *,
        project: str,
        required_labels: list[str],
        created_after: datetime,
    ) -> list[dict]:
        items: list[dict] = []
        cursor: str | None = None

        while True:
            data = self.graphql(
                LIST_WORK_ITEMS_QUERY,
                {
                    "fullPath": project,
                    "labels": required_labels,
                    "createdAfter": format_iso8601(created_after),
                    "cursor": cursor,
                },
            )
            project_data = data.get("project")
            if project_data is None:
                raise RuntimeError(f"Project not found: {project}")

            conn = project_data["workItems"]
            for node in conn["nodes"]:
                items.append(extract_work_item(node))

            page_info = conn["pageInfo"]
            if not page_info["hasNextPage"]:
                break
            cursor = page_info["endCursor"]

        return items

    def is_in_factory(self, work_item_id: str) -> bool:
        data = self.graphql(CHECK_IN_FACTORY_QUERY, {"id": work_item_id})
        work_item = data.get("workItem") or {}
        features = work_item.get("features") or {}
        agent_plan = features.get("agentPlan") or {}
        software_factory = agent_plan.get("softwareFactory") or {}
        return bool(software_factory.get("inFactory"))

    def send_to_software_factory(self, work_item_id: str) -> None:
        data = self.graphql(SEND_TO_SOFTWARE_FACTORY_MUTATION, {"id": work_item_id})
        result = data["workItemSendToSoftwareFactory"]
        errors = result.get("errors") or []
        if errors:
            raise RuntimeError("; ".join(errors))

    def add_label(self, *, project: str, iid: str, label: str) -> None:
        encoded_project = quote(project, safe="")
        self.run_glab(
            [
                "api",
                "--method",
                "PUT",
                f"projects/{encoded_project}/issues/{iid}",
                "-f",
                f"add_labels={label}",
            ]
        )


def sweep(
    client,
    *,
    project: str,
    required_labels: list[str],
    marker_label: str,
    excluded_labels: set[str],
    max_age_days: int,
    limit: int,
    apply: bool,
    now: datetime | None = None,
) -> dict:
    reference_now = now or datetime.now(timezone.utc)
    cutoff = reference_now - timedelta(days=max_age_days)

    candidates = client.list_unassigned_issues(
        project=project,
        required_labels=required_labels,
        created_after=cutoff,
    )

    selected: list[dict] = []
    skipped: list[dict] = []
    enrolled: list[dict] = []
    failed: list[dict] = []

    for item in candidates:
        reason = evaluate_local_filters(
            item,
            cutoff=cutoff,
            marker_label=marker_label,
            excluded_labels=excluded_labels,
        )
        if reason is not None:
            skipped.append({"iid": item["iid"], "title": item["title"], "reason": reason})
            continue

        if len(selected) >= limit:
            skipped.append({"iid": item["iid"], "title": item["title"], "reason": "limit_reached"})
            continue

        if client.is_in_factory(item["id"]):
            skipped.append(
                {"iid": item["iid"], "title": item["title"], "reason": "already_in_factory"}
            )
            continue

        selected.append(item)

    if apply:
        for item in selected:
            try:
                client.send_to_software_factory(item["id"])
                client.add_label(project=project, iid=item["iid"], label=marker_label)
                enrolled.append(
                    {"iid": item["iid"], "title": item["title"], "web_url": item["web_url"]}
                )
            except Exception as exc:
                failed.append(
                    {"iid": item["iid"], "title": item["title"], "error": str(exc)}
                )

    return {
        "project": project,
        "mode": "apply" if apply else "dry-run",
        "cutoff": format_iso8601(cutoff),
        "marker_label": marker_label,
        "limit": limit,
        "selected": [
            {
                "iid": item["iid"],
                "created_at": item["created_at"],
                "author": item["author"],
                "title": item["title"],
                "web_url": item["web_url"],
            }
            for item in selected
        ],
        "enrolled": enrolled,
        "skipped": skipped,
        "failed": failed,
    }


def render_report(summary: dict) -> str:
    lines = [
        f"Software Factory sweep ({summary['mode']}) for {summary['project']}",
        f"Cutoff: {summary['cutoff']} | Marker label: {summary['marker_label']} | Limit: {summary['limit']}",
        "",
    ]

    if summary["mode"] == "dry-run":
        lines.append(f"Selected ({len(summary['selected'])}):")
        for item in summary["selected"]:
            lines.append(
                f"  #{item['iid']} [{item['created_at'][:10]}] @{item['author']} - {item['title']}"
            )
    else:
        lines.append(f"Enrolled ({len(summary['enrolled'])}):")
        for item in summary["enrolled"]:
            lines.append(f"  #{item['iid']} - {item['title']} ({item['web_url']})")

    if summary["skipped"]:
        lines.append("")
        lines.append(f"Skipped ({len(summary['skipped'])}):")
        for item in summary["skipped"]:
            lines.append(f"  #{item['iid']} [{item['reason']}] - {item['title']}")

    if summary["failed"]:
        lines.append("")
        lines.append(f"Failed ({len(summary['failed'])}):")
        for item in summary["failed"]:
            lines.append(f"  #{item['iid']} - {item['error']}")

    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sweep recent unassigned bugs into the GitLab Software Factory."
    )
    parser.add_argument("--project", default=DEFAULT_PROJECT)
    parser.add_argument(
        "--required-label",
        action="append",
        dest="required_labels",
        default=None,
    )
    parser.add_argument("--marker-label", default=DEFAULT_MARKER_LABEL)
    parser.add_argument(
        "--exclude-label",
        action="append",
        dest="excluded_labels",
        default=None,
    )
    parser.add_argument("--max-age-days", type=int, default=DEFAULT_MAX_AGE_DAYS)
    parser.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.max_age_days <= 0:
        print("--max-age-days must be positive", file=sys.stderr)
        return 2
    if args.limit <= 0:
        print("--limit must be positive", file=sys.stderr)
        return 2

    required_labels = args.required_labels or list(DEFAULT_REQUIRED_LABELS)
    excluded_labels = (
        set(args.excluded_labels)
        if args.excluded_labels is not None
        else set(DEFAULT_EXCLUDED_LABELS)
    )

    summary = sweep(
        GlabClient(),
        project=args.project,
        required_labels=required_labels,
        marker_label=args.marker_label,
        excluded_labels=excluded_labels,
        max_age_days=args.max_age_days,
        limit=args.limit,
        apply=args.apply,
    )

    if args.as_json:
        print(json.dumps(summary, indent=2))
    else:
        print(render_report(summary))

    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
