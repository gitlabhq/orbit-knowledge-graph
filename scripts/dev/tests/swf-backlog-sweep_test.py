#!/usr/bin/env python3

import importlib.util
import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock


SCRIPT_PATH = Path(__file__).resolve().parent.parent / "swf-backlog-sweep.py"
SPEC = importlib.util.spec_from_file_location("swf_backlog_sweep", SCRIPT_PATH)
assert SPEC is not None and SPEC.loader is not None
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


NOW = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)


def make_item(
    iid: str,
    *,
    created_at: str = "2026-12-10T12:00:00Z",
    labels: list[str] | None = None,
    status: str = "New",
    author: str = "dgruzd",
) -> dict:
    return {
        "id": f"gid://gitlab/WorkItem/{iid}",
        "iid": iid,
        "title": f"Bug {iid}",
        "created_at": created_at,
        "web_url": f"https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/work_items/{iid}",
        "author": author,
        "status": status,
        "labels": labels if labels is not None else ["type::bug", "orbit::indexing"],
    }


class FakeClient:
    def __init__(
        self,
        items: list[dict],
        *,
        in_factory_ids: set[str] | None = None,
        fail_send_ids: set[str] | None = None,
    ) -> None:
        self.items = items
        self.in_factory_ids = in_factory_ids or set()
        self.fail_send_ids = fail_send_ids or set()
        self.checked_factory_ids: list[str] = []
        self.sent_ids: list[str] = []
        self.labeled: list[tuple[str, str]] = []

    def list_unassigned_issues(self, *, project, required_labels, created_after):
        return list(self.items)

    def is_in_factory(self, work_item_id: str) -> bool:
        self.checked_factory_ids.append(work_item_id)
        return work_item_id in self.in_factory_ids

    def send_to_software_factory(self, work_item_id: str) -> None:
        if work_item_id in self.fail_send_ids:
            raise RuntimeError("send failed")
        self.sent_ids.append(work_item_id)

    def add_label(self, *, project: str, iid: str, label: str) -> None:
        self.labeled.append((iid, label))


class SwfBacklogSweepTest(unittest.TestCase):
    def test_filters_age_marker_excluded_status_and_in_factory(self) -> None:
        items = [
            make_item("101", created_at="2026-11-30T11:59:59Z"),
            make_item("102", labels=["type::bug", "built-with-sf"]),
            make_item("103", labels=["type::bug", "orbit::monetization"]),
            make_item("104", status="In dev"),
            make_item("105"),
            make_item("106"),
            make_item("107"),
        ]
        client = FakeClient(items, in_factory_ids={"gid://gitlab/WorkItem/105"})

        summary = MOD.sweep(
            client,
            project=MOD.DEFAULT_PROJECT,
            required_labels=["type::bug"],
            marker_label="built-with-sf",
            excluded_labels=set(MOD.DEFAULT_EXCLUDED_LABELS),
            max_age_days=14,
            limit=1,
            apply=False,
            now=NOW,
        )

        self.assertEqual([item["iid"] for item in summary["selected"]], ["106"])
        self.assertEqual(client.sent_ids, [])
        self.assertEqual(client.labeled, [])
        self.assertEqual(
            client.checked_factory_ids,
            ["gid://gitlab/WorkItem/105", "gid://gitlab/WorkItem/106"],
        )

        reasons = {entry["iid"]: entry["reason"] for entry in summary["skipped"]}
        self.assertEqual(
            reasons,
            {
                "101": "older_than_max_age",
                "102": "already_labeled",
                "103": "excluded_label:orbit::monetization",
                "104": "status_already_active:In dev",
                "105": "already_in_factory",
                "107": "limit_reached",
            },
        )

    def test_apply_sends_and_adds_marker_label_and_skips_label_on_send_error(self) -> None:
        items = [make_item("201"), make_item("202")]
        client = FakeClient(items, fail_send_ids={"gid://gitlab/WorkItem/201"})

        summary = MOD.sweep(
            client,
            project=MOD.DEFAULT_PROJECT,
            required_labels=["type::bug"],
            marker_label="built-with-sf",
            excluded_labels=set(),
            max_age_days=14,
            limit=5,
            apply=True,
            now=NOW,
        )

        self.assertEqual([item["iid"] for item in summary["enrolled"]], ["202"])
        self.assertEqual([item["iid"] for item in summary["failed"]], ["201"])
        self.assertEqual(client.sent_ids, ["gid://gitlab/WorkItem/202"])
        self.assertEqual(client.labeled, [("202", "built-with-sf")])

    def test_exact_14_day_boundary_is_included(self) -> None:
        items = [make_item("301", created_at="2026-12-01T12:00:00Z")]
        client = FakeClient(items)

        summary = MOD.sweep(
            client,
            project=MOD.DEFAULT_PROJECT,
            required_labels=["type::bug"],
            marker_label="built-with-sf",
            excluded_labels=set(),
            max_age_days=14,
            limit=5,
            apply=False,
            now=NOW,
        )

        self.assertEqual([item["iid"] for item in summary["selected"]], ["301"])

    def test_glab_client_formats_graphql_and_label_requests(self) -> None:
        client = MOD.GlabClient()
        ok_proc = mock.Mock(returncode=0, stdout='{"data": {"ok": true}}', stderr="")

        with mock.patch.object(MOD.subprocess, "run", return_value=ok_proc) as run_mock:
            data = client.graphql("query { ok }", {"labels": ["type::bug"], "cursor": None})
            self.assertEqual(data, {"ok": True})
            call_args = run_mock.call_args
            self.assertEqual(call_args.args[0], ["glab", "api", "graphql", "--input", "-"])
            self.assertEqual(
                json.loads(call_args.kwargs["input"]),
                {"query": "query { ok }", "variables": {"labels": ["type::bug"]}},
            )

        with mock.patch.object(MOD.subprocess, "run", return_value=ok_proc) as run_mock:
            client.add_label(
                project="gitlab-org/orbit/knowledge-graph",
                iid="1669",
                label="built-with-sf",
            )
            self.assertEqual(
                run_mock.call_args.args[0],
                [
                    "glab",
                    "api",
                    "--method",
                    "PUT",
                    "projects/gitlab-org%2Forbit%2Fknowledge-graph/issues/1669",
                    "-f",
                    "add_labels=built-with-sf",
                ],
            )


if __name__ == "__main__":
    unittest.main()
