# Release policy

This project has two artifact lines because Quarkus 4 is an incompatible platform-major upgrade from Quarkus 3.40.x. The extension does not promise one artifact to support both platforms.

## Version sequences

These are the proposed first published versions; the repository has no existing release tags or GitHub releases to continue from:

| Platform line | First release | Subsequent patch releases |
|---|---:|---|
| Quarkus 3.40.x maintenance (`3.40.x` branch) | `1.0.0` | `1.0.1`, `1.0.2`, … (`1.0.patch`) |
| Quarkus 4 mainline (`main`) | `2.0.0` | `2.0.1`, `2.0.2`, … (`2.0.patch`) |

The major-version increase on the Quarkus 4 line signals the incompatible platform change. Patch releases increment only the patch component; this policy does not set a feature/minor-release schedule. Do not reuse versions between the lines.

## Quarkus 3.40.x maintenance scope

The `3.40.x` line remains on Quarkus 3.40, Java 17, and Jackson 2. It receives bug and security fixes only, through **2027-09-30**, the end of the upstream Quarkus 3.40 LTS support window, unless support is explicitly renewed. It does not receive new features or Quarkus 4-only changes. Forward-port fixes that apply to both lines to the Quarkus 4 mainline.

## Release pull requests

Follow the [Quarkiverse release process](https://hub.quarkiverse.io/release/):

1. Create the release branch in the **origin repository** (not a fork).
2. For a maintenance release, base that branch on `3.40.x` and target the release pull request at **`3.40.x`**, not `main`. Mainline release pull requests target `main`.
3. In `.github/project.yml`, set `release.current-version` to the release being prepared and `release.next-version` to the next development version. For example, a first maintenance release uses `1.0.0` as `current-version`; the next maintenance release uses `1.0.1`. Mainline starts at `2.0.0`.
4. Once the release pull request is merged, the configured Quarkiverse Release workflow pushes the generated tag and publishes the artifact to Sonatype. The release should then be recorded as a GitHub release.

## Publishing is not configured yet

As checked on 2026-12-25, this repository is `Saphri/quarkus-nats-cache`, not hosted in the `quarkiverse` GitHub organization. It has no `.github/project.yml`, no release workflow, no release tags or GitHub releases, no Actions secrets, and no GitHub Actions environments. Therefore neither line can be published through the Quarkiverse process yet.

Before any release, the repository must be enrolled in or authorized for Quarkiverse release automation, and the origin repository must have the required release workflow and `.github/project.yml`. The GitHub tag-push and Sonatype/Maven Central publishing credentials must be available through the authorized organization setup. Do not create substitute credentials or attempt publication before these prerequisites are in place. A release pull request alone cannot publish artifacts without this workflow and organization access.
