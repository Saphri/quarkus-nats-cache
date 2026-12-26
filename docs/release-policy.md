# Release policy

This project has two artifact lines because Quarkus 4 is an incompatible platform-major upgrade from Quarkus 3.40.x. The extension does not promise one artifact to support both platforms.

## Version sequences

These are the first release versions; the repository has no existing release tags or GitHub releases to continue from:

| Platform line | First release | Subsequent patch releases |
|---|---:|---|
| Quarkus 3.40.x maintenance (`3.40.x` branch) | `1.0.0` | `1.0.1`, `1.0.2`, … (`1.0.patch`) |
| Quarkus 4 mainline (`main`) | `2.0.0` | `2.0.1`, `2.0.2`, … (`2.0.patch`) |

The major-version increase on the Quarkus 4 line signals the incompatible platform change. Patch releases increment only the patch component; this policy does not set a feature/minor-release schedule. Do not reuse versions between the lines.

## Quarkus 3.40.x maintenance scope

The `3.40.x` line remains on Quarkus 3.40, Java 17, and Jackson 2. It receives bug and security fixes only, through **2027-09-30**, the end of the upstream Quarkus 3.40 LTS support window, unless support is explicitly renewed. It does not receive new features or Quarkus 4-only changes. Forward-port fixes that apply to both lines to the Quarkus 4 mainline.

## Publishing a release

Releases are published to [GitHub Packages](https://github.com/Saphri/quarkus-nats-cache/packages) and [GitHub Releases](https://github.com/Saphri/quarkus-nats-cache/releases) from the manual `Release` workflow on `main` or `3.40.x`:

```shell
gh workflow run release.yml --ref main -f version=2.0.0 -f dry_run=true
gh workflow run release.yml --ref 3.40.x -f version=1.0.0 -f dry_run=true
```

`dry_run` defaults to `true`. A dry run validates the version, waits for the latest `Build` run for the branch commit to succeed, builds and tests the versioned source, and publishes nothing. Set `dry_run=false` to publish the parent and extension modules to GitHub Packages, push the `vX.Y.Z` tag, and create the GitHub Release. Release commits exist only on the tag; `main` and `3.40.x` stay at `999-SNAPSHOT`. Mainline releases are marked latest; maintenance releases are not.

Release versions are never reused between lines. The workflow accepts `2.0.z` on `main` and `1.0.z` on `3.40.x` and rejects versions that are not greater than the previous release on that line.
