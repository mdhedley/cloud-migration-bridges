import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]


class ReleaseWorkflowsAndMultiBridgeHardeningTests(unittest.TestCase):
    def test_publish_sdks_publishes_verified_artifacts(self) -> None:
        txt = (ROOT / ".github/workflows/publish-sdks.yml").read_text(encoding="utf-8")
        # npm must publish verified .tgz tarballs, not workspace directories.
        self.assertNotIn("pnpm --filter", txt)
        self.assertIn("npm publish ./cloud-migration-bridges-core-*.tgz --access public --provenance", txt)
        self.assertIn('npm publish ./cloud-migration-bridges-"${slug}"-*.tgz --access public --provenance', txt)
        self.assertIn("sha256sum -c SHA256SUMS.txt", txt)
        # PyPI must not re-match core via wildcard dist/cloud_migration_bridges_*.
        self.assertNotIn("uv publish dist/cloud_migration_bridges_*\n", txt)
        self.assertIn("uv publish dist/cloud_migration_bridges_core-*.whl dist/cloud_migration_bridges_core-*.tar.gz", txt)

    def test_release_workflow_signs_and_attests_cli_without_clobber(self) -> None:
        txt = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        self.assertNotIn("golang:1.26-bookworm", txt)
        self.assertNotIn("--clobber", txt)
        self.assertIn("cosign sign-blob --yes", txt)
        self.assertIn('--bundle "${DIST_DIR}/SHA256SUMS.txt.sigstore.json"', txt)
        self.assertNotIn("--output-bundle", txt)
        self.assertIn("SHA256SUMS.txt.sigstore.json", txt)
        self.assertIn("actions/attest-build-provenance@4d101475d8b20a2381f78447822ac1eab6504dd8", txt)
        self.assertIn("already contains immutable CLI assets", txt)

    def test_publish_sdks_uses_maven_settings_for_gpg_passphrase(self) -> None:
        wf_txt = (ROOT / ".github/workflows/publish-sdks.yml").read_text(encoding="utf-8")
        pom_txt = (ROOT / "sdks/java/pom.xml").read_text(encoding="utf-8")
        self.assertNotIn("-Dgpg.passphrase=", wf_txt)
        self.assertIn("<id>gpg.passphrase</id>", wf_txt)
        self.assertIn("<passphrase>${env.MAVEN_GPG_PASSPHRASE}</passphrase>", wf_txt)
        self.assertIn('chmod 600 "${HOME}/.m2/settings.xml"', wf_txt)
        self.assertIn("<passphraseServerId>gpg.passphrase</passphraseServerId>", pom_txt)

    def test_layer3_train_disables_pull_request_target(self) -> None:
        wf_txt = (ROOT / ".github/workflows/weekly-layer3-train.yml").read_text(encoding="utf-8")
        self.assertNotIn("pull_request_target", wf_txt)
        self.assertIn("target_ref:", wf_txt)

    def test_ci_bootstrap_pins_wif_and_requires_reviewers(self) -> None:
        tf_txt = (ROOT / "infra/ci-bootstrap/gcp/main.tf").read_text(encoding="utf-8")
        self.assertIn("assertion.repository_owner_id", tf_txt)
        self.assertIn("assertion.job_workflow_ref", tf_txt)
        self.assertIn("assertion.environment == 'gcp-live-train'", tf_txt)
        sh_txt = (ROOT / "infra/ci-bootstrap/bootstrap-all.sh").read_text(encoding="utf-8")
        self.assertIn("Failed to configure required reviewers on 'gcp-live-train'", sh_txt)
        self.assertNotIn("fallback gracefully without reviewers", sh_txt)

    def test_all_15_bridge_modules_declare_and_forward_shared_inputs(self) -> None:
        modules_dir = ROOT / "terraform/modules"
        bridge_dirs = sorted(
            d for d in modules_dir.iterdir() if d.is_dir() and d.name != "_shared"
        )
        self.assertEqual(len(bridge_dirs), 15)
        required = (
            "workload_identity_pool_id",
            "vpc_subnetwork_id",
            "manage_project_iam_audit_config",
        )
        for mod in bridge_dirs:
            vtxt = (mod / "variables.tf").read_text(encoding="utf-8")
            mtxt = (mod / "main.tf").read_text(encoding="utf-8")
            shared_match = re.search(r'module "shared"\s*\{', mtxt)
            self.assertIsNotNone(shared_match, f"missing module shared in {mod.name}")
            assert shared_match is not None
            start = shared_match.start()
            depth = 0
            end = start
            for i in range(start, len(mtxt)):
                if mtxt[i] == "{":
                    depth += 1
                elif mtxt[i] == "}":
                    depth -= 1
                    if depth == 0:
                        end = i
                        break
            shared_block = mtxt[start : end + 1]
            for var_name in required:
                self.assertIn(f'variable "{var_name}"', vtxt, f"{mod.name} missing variable {var_name}")
                self.assertRegex(
                    shared_block,
                    rf"{var_name}\s*=\s*var\.{var_name}",
                    f"{mod.name} does not forward {var_name} to module.shared",
                )


if __name__ == "__main__":
    unittest.main()
