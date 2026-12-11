import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"


class PublicRunnerWorkflowTests(unittest.TestCase):
    def test_operational_workflows_do_not_use_artifacts(self) -> None:
        for path in sorted(WORKFLOWS.glob("*.yml")):
            if path.name == "ci.yml":
                continue
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("actions/upload-artifact", text, path.name)
            self.assertNotIn("actions/download-artifact", text, path.name)
            self.assertNotIn("gh run download", text, path.name)

    def test_operational_workflows_use_repository_configuration(self) -> None:
        workflow_names = {path.name for path in WORKFLOWS.glob("*.yml")}
        self.assertEqual(
            workflow_names,
            {
                "ci.yml",
                "prepare-lookup.yml",
                "resolve-amazon-marketplace.yml",
                "resolve-link-lookup.yml",
                "resolve-view-metrics.yml",
                "refresh-media-cache.yml",
            },
        )
        for name in [
            "prepare-lookup.yml",
            "resolve-amazon-marketplace.yml",
            "resolve-link-lookup.yml",
            "resolve-view-metrics.yml",
            "refresh-media-cache.yml",
        ]:
            text = (WORKFLOWS / name).read_text(encoding="utf-8")
            self.assertIn("RCLONE_CONFIG_GDRIVE", text)
            self.assertIn("vars.", text)

    def test_amazon_marketplace_resolution_is_drive_only_and_sanitized(self) -> None:
        text = (WORKFLOWS / "resolve-amazon-marketplace.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("amazon-marketplace-lookup-input-${RUN_KEY}.csv", text)
        self.assertIn('$RUNNER_TEMP/amazon-marketplace-results', text)
        self.assertIn("RUNS_REMOTE_DIR", text)
        self.assertIn("row evidence: private Drive output only", text)
        self.assertIn("resolve_amazon_marketplace_lookup.py", text)
        self.assertIn('>"$log_file" 2>&1', text)
        self.assertNotIn("curl ", text)
        self.assertNotIn("RUNS_FOLDER_ID", text)

    def test_view_metrics_is_drive_only(self) -> None:
        text = (WORKFLOWS / "resolve-view-metrics.yml").read_text(encoding="utf-8")
        self.assertIn("view-shards/$GITHUB_RUN_ID", text)
        self.assertIn("view-shard-results/$GITHUB_RUN_ID", text)
        self.assertIn("view-retry-state/$GITHUB_RUN_ID", text)
        self.assertIn("rclone_retry rclone", text)
        self.assertIn(" copy ", text)
        self.assertIn(" copyto ", text)

    def test_view_metrics_preserves_date_scope_and_isolates_amazon_jp_scope(self) -> None:
        text = (WORKFLOWS / "resolve-view-metrics.yml").read_text(encoding="utf-8")
        self.assertIn('lookup_scope:', text)
        self.assertIn('default: "date"', text)
        self.assertIn('date)', text)
        self.assertIn('if ! [[ "$TARGET_DATE" =~ ^[0-9]{6}$ ]]', text)
        self.assertIn('${RUNS_REMOTE_DIR%/}/$TARGET_DATE', text)
        self.assertIn(
            '${RUNS_REMOTE_DIR%/}/amazon-jp/view-lookups/$TARGET_DATE', text
        )
        self.assertIn('amazon-jp-view-lookup-input-${TARGET_DATE}.csv', text)
        self.assertIn(
            'amazon-jp-view-lookup-runner-map-${TARGET_DATE}.csv', text
        )
        self.assertIn('--lookup-scope "$LOOKUP_SCOPE"', text)
        self.assertIn('group: resolve-view-metrics-${{ inputs.lookup_scope }}-${{ inputs.target_date }}', text)

    def test_view_metrics_guards_scrapling_import_and_total_request_failure(self) -> None:
        text = (WORKFLOWS / "resolve-view-metrics.yml").read_text(encoding="utf-8")
        self.assertIn('"apify-fingerprint-datapoints==0.13.0"', text)
        self.assertIn("from scrapling.fetchers import DynamicFetcher", text)
        self.assertIn("from scrapling.fetchers import StealthyFetcher", text)
        self.assertLess(
            text.index("copy view-results/retry-state"),
            text.index("all {total_rows} view metric rows ended as request_error"),
        )


    def test_view_metrics_full_run_defaults_backoff_and_drive_retry_jitter(self) -> None:
        text = (WORKFLOWS / "resolve-view-metrics.yml").read_text(encoding="utf-8")
        self.assertIn('description: "Smoke limit. 0 processes all rows."\n        required: true\n        default: "0"', text)
        self.assertIn('description: "Maximum concurrent shard jobs"\n        required: true\n        default: "20"', text)
        self.assertIn("rate_limit_retries:", text)
        self.assertIn('--rate-limit-retries "$RATE_LIMIT_RETRIES"', text)
        self.assertIn("RANDOM % (delay + 1)", text)
        self.assertNotIn("max_attempts=5", text)
        self.assertIn("hashFiles(format('shard-results/shard-{0}.csv', matrix.shard))", text)

    def test_view_metrics_reprobes_shards_blocked_at_start_on_fresh_runners(self) -> None:
        text = (WORKFLOWS / "resolve-view-metrics.yml").read_text(encoding="utf-8")
        probe = text[text.index("  probe:\n"):text.index("  plan_retry:\n")]
        plan = text[text.index("  plan_retry:\n"):text.index("  reprobe:\n")]
        finalize = text[text.index("  finalize:\n"):]
        self.assertIn("    steps: &probe_shard_steps\n", probe)
        self.assertIn("--skip-backoff-if-blocked-at-start", probe)
        self.assertIn("view-shard-results/$GITHUB_RUN_ID", probe)
        self.assertIn("    steps: &plan_retry_steps\n", plan)
        self.assertIn("plan-blocked-retry", plan)
        self.assertIn("view-shard-results/$GITHUB_RUN_ID", plan)
        # A runner blocked from the first row did not recover by waiting
        # (2026-12-11), so every retry round also stops at once and the next
        # round moves the shard to another fresh runner, up to three rounds.
        rounds = [("plan_retry", "reprobe", "probe"), ("plan_retry_2", "reprobe_2", "reprobe"), ("plan_retry_3", "reprobe_3", "reprobe_2")]
        for plan_job, reprobe_job, previous in rounds:
            reprobe = text[text.index(f"  {reprobe_job}:\n"):]
            reprobe = reprobe[:reprobe.index("\n\n  ") + 1]
            self.assertIn(f"      - {plan_job}\n", reprobe)
            self.assertIn(f"needs.{plan_job}.outputs.has_retry == 'true'", reprobe)
            self.assertIn(f"fromJson(needs.{plan_job}.outputs.matrix)", reprobe)
            self.assertIn("    steps: *probe_shard_steps\n", reprobe)
            self.assertIn(f"      - {reprobe_job}\n", finalize)
            if plan_job != "plan_retry":
                later_plan = text[text.index(f"  {plan_job}:\n"):]
                later_plan = later_plan[:later_plan.index("\n\n  ") + 1]
                self.assertIn(f"      - {previous}\n", later_plan)
                self.assertIn(f"needs.{previous}.result == 'success'", later_plan)
                self.assertIn("    steps: *plan_retry_steps\n", later_plan)
                self.assertIn(f"      - {plan_job}\n", finalize)
        self.assertNotIn("  reprobe_4:\n", text)
        self.assertIn("!contains(needs.*.result, 'failure')", finalize)
        self.assertIn("!contains(needs.*.result, 'cancelled')", finalize)

    def test_every_workflow_installs_pinned_rclone_through_shared_action(self) -> None:
        action = (WORKFLOWS.parent / "actions" / "install-rclone" / "action.yml").read_text(encoding="utf-8")
        self.assertIn("using: composite", action)
        self.assertRegex(action, r"\n    default: v\d+\.\d+\.\d+\n")
        self.assertRegex(action, r"\n    default: [0-9a-f]{64}\n")
        self.assertIn("https://downloads.rclone.org/${PINNED_RCLONE_VERSION}/$zip", action)
        self.assertIn("sha256sum --check --quiet -", action)
        # apt stays only as a fallback after a failed download or checksum.
        self.assertLess(action.index("sha256sum"), action.index("apt-get update"))
        # rclone treats RCLONE_<FLAG> variables as flags; RCLONE_VERSION broke a run.
        self.assertNotRegex(action, r"\n\s+RCLONE_(VERSION|SHA256):")

        users = 0
        for workflow in sorted(WORKFLOWS.glob("*.yml")):
            text = workflow.read_text(encoding="utf-8")
            self.assertNotIn("apt-get install --yes rclone", text, workflow.name)
            self.assertNotIn("PINNED_RCLONE", text, workflow.name)
            steps = text.split("      - name: Install rclone\n")[1:]
            for step in steps:
                body = step.split("      - name:", 1)[0]
                self.assertEqual(body.strip(), "uses: ./.github/actions/install-rclone", workflow.name)
                # A local action needs the repository checked out first.
                self.assertIn("uses: actions/checkout@", text[:text.index(step)], workflow.name)
            if steps:
                users += 1
        self.assertEqual(users, 5)

if __name__ == "__main__":
    unittest.main()
