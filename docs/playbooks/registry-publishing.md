# Package & Module Registry Publishing Playbook (`v0.6.0`)

This guide covers all distribution channels for **`cloud-migration-bridges`**: CLI tools (`bridge-compass`, `bridge-asl-transpiler`), Go modules, the 40 Stage 2 polyglot SDK packages, and the 15 composable Terraform / OpenTofu modules.

---

## 1. Channels Live Today (`v0.5.1`)

### Homebrew Tap (`mdhedley/homebrew-tap`)
Pre-built macOS (`arm64`/`amd64`) and Linux (`arm64`/`amd64`) binaries are distributed via [`mdhedley/homebrew-tap`](https://github.com/mdhedley/homebrew-tap):

```bash
brew install mdhedley/tap/bridge-compass
brew install mdhedley/tap/bridge-asl-transpiler
```

When cutting a new release tag `vX.Y.Z`, update the tap formulas from its `SHA256SUMS.txt`:

```bash
git clone git@github.com:mdhedley/homebrew-tap.git /tmp/homebrew-tap
./scripts/update_homebrew_tap.sh vX.Y.Z /tmp/homebrew-tap
(cd /tmp/homebrew-tap && git diff && git commit -am "chore: bump to vX.Y.Z" && git push origin main)
```

### Direct POSIX Installer (`scripts/install.sh`)
Verified against `SHA256SUMS.txt`:

```bash
curl -fsSL https://raw.githubusercontent.com/mdhedley/cloud-migration-bridges/main/scripts/install.sh | sh
# Optional flags: --bin <bridge-compass|bridge-asl-transpiler|all> --version vX.Y.Z --install-dir <dir>
```

### Go Module Proxy (`tools/bridge-compass`)
`tools/bridge-compass/v0.5.1` is tagged so `go install` resolves cleanly via `proxy.golang.org`:

```bash
go install github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/cmd/bridge-compass@v0.5.1
```

To release Go SDK module tags (`sdks/go/*`) for `v0.6.0`, use [`scripts/tag_go_modules.sh`](../../scripts/tag_go_modules.sh):
1. Tag and push the leaf modules first (`bridges/pkg/querycore/v0.6.0`, `sdks/go/core/v0.6.0`, `tools/bridge-compass/v0.6.0`).
2. Remove the local `../` `replace` directives in the 7 consumer `sdks/go/<bridge>/go.mod` files and `require` `v0.6.0`.
3. Run `./scripts/tag_go_modules.sh v0.6.0 --push`.

---

## 2. Stage 2 SDK Registry Setup (`v0.6.0`)

> **Preview Status for Partial Wrappers (`v0.6.0` Publish Gate):** Before publishing packages to public registries, verify per-language maturity in [`sdks/README.md`](../../sdks/README.md#per-language-stage-2-maturity--implemented-operation-coverage) and `manifests/*.manifest.json` (`stage2Maturity` / `stage2ImplementedOperations`). Partial `.NET` wrappers (`CloudMigrationBridges.Aws.DynamoDb`, `CloudMigrationBridges.Aws.S3Advanced`, `CloudMigrationBridges.Azure.BlobStorage`, `CloudMigrationBridges.SecretsConfigKms`) carry `-preview.1` prerelease versions, `[Preview]` descriptions, and `preview` NuGet tags; partial `Go` modules (`awsdynamodb`, `s3adv`, `secretskms`, `azblob`) and partial `Java`/`TypeScript` wrappers are explicitly documented as **Preview** with their implemented operation subsets.

All 4 non-Go Stage 2 workspaces are automated via [`.github/workflows/publish-sdks.yml`](../../.github/workflows/publish-sdks.yml).

### Dry-Run Validation (No Credentials Required)
Run the workflow in `dry_run=true` mode before setting up registry credentials or cutting `v0.6.0`:

```bash
gh workflow run publish-sdks.yml -R mdhedley/cloud-migration-bridges --ref main \
  -f version=0.5.1 -f dry_run=true -f target=all
```

### One-Time External Registry Setup

| Registry | One-Time Account / Portal Setup | GitHub Repository Secret(s) |
|---|---|---|
| **PyPI** (`8` `cloud-migration-bridges-*` packages) | Register Trusted Publishers (GitHub Actions OIDC, workflow `publish-sdks.yml`) under each package in [pypi.org](https://pypi.org/manage/account/publishing/). Zero API tokens required. | *(None — keyless OIDC)* |
| **npm** (`@cloud-migration-bridges/*`, `8` packages) | Create the `@cloud-migration-bridges` org on [npmjs.com](https://www.npmjs.com/) and mint an automation access token with Publish permission. All `package.json` files already set `"publishConfig": { "access": "public" }`. | `NPM_TOKEN` |
| **NuGet** (`CloudMigrationBridges.*`, `8` packages) | Sign in to [nuget.org](https://www.nuget.org/) and generate an API key scoped to `CloudMigrationBridges.*` push operations. | `NUGET_API_KEY` |
| **Maven Central** (`io.github.mdhedley:*`, `8` artifacts) | Verify the `io.github.mdhedley` namespace on [central.sonatype.com](https://central.sonatype.com/), generate a Portal User Token, and create an armored GPG signing key (`gpg --export-secret-keys --armor`). `sdks/java/pom.xml` already configures the opt-in `-Pcentral-release` profile (`central-publishing-maven-plugin`). | `MAVEN_CENTRAL_USERNAME`, `MAVEN_CENTRAL_PASSWORD`, `MAVEN_GPG_PRIVATE_KEY`, `MAVEN_GPG_PASSPHRASE` |

### Executing the `v0.6.0` SDK Publish
1. Bump versions to `0.6.0` across `sdks/python/packages/*/pyproject.toml` (+ `uv.lock`), `sdks/typescript/packages/*/package.json`, `sdks/dotnet/Directory.Build.props` (+ `.csproj` Core refs), `sdks/java/**/pom.xml`, and `sdks/go/` tags.
2. Promote to `main`, verify with `dry_run=true`, then run:
   ```bash
   gh workflow run publish-sdks.yml -R mdhedley/cloud-migration-bridges --ref main \
     -f version=0.6.0 -f dry_run=false -f target=all
   ```

---

## 3. Terraform & OpenTofu Registry Publishing

Direct Git subpath references already work today without a registry entry:

```hcl
module "dynamodb_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-dynamodb?ref=v0.5.1"
  ...
}
```

The public **Terraform Registry** and **OpenTofu Registry** require repositories to follow the strict `<NAMESPACE>/terraform-<PROVIDER>-<NAME>` naming convention with a `modules/` directory at repo root (so `terraform-google-cloud-migration-bridges` exposes `registry.terraform.io/mdhedley/cloud-migration-bridges/google//modules/<slug>`).

To publish there in `v0.6.0`:
1. Create a public mirror repository `mdhedley/terraform-google-cloud-migration-bridges` whose root `modules/` tracks `terraform/modules/*` from this monorepo on each `vX.Y.Z` tag.
2. Register `mdhedley/terraform-google-cloud-migration-bridges` on [registry.terraform.io](https://registry.terraform.io/) and open a PR against [opentofu/registry](https://github.com/opentofu/registry) for OpenTofu discovery.
