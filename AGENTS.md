# AGENTS.md

Quarkus extension providing NATS JetStream KV as a backend for the Quarkus cache API (`@CacheResult`, `io.quarkus.cache.Cache`). User docs live in `README.md`.

## Build & test

Always use `./mvnw` (wrapper version pinned in `.mvn/wrapper/maven-wrapper.properties`), even though the devcontainer also installs system Maven.

- **Full unit build**: `./mvnw install` (CI runs `./mvnw -B clean install -Dno-format`). Builds all modules and runs `runtime` and `deployment` tests; skips `integration-tests` (`<skipITs>true</skipITs>`).
- **Single unit test**: `./mvnw -pl runtime test -Dtest=KeyCodecTest` (or `Class#method`).
- **Integration tests (JVM)**: run `./mvnw install` first (`integration-tests` resolves the extension from the local Maven repo), then:
  `./mvnw -pl integration-tests verify -DskipITs=false`
- **Native build + ITs (CI flags)**:
  `./mvnw -B install -Dnative -Dquarkus.native.container-build -Dnative.surefire.skip`
  - `-Dnative.surefire.skip` is required: `integration-tests/pom.xml` sets `<skipTests>${native.surefire.skip}</skipTests>` in the `native-image` profile without defining a default value, leaving the property unresolved if omitted.
  - Omit `-Dquarkus.native.container-build` only when `native-image` is on `PATH` (provided by Mandrel in `.devcontainer/devcontainer.json`).

## Code formatting

Spotless enforces the Eclipse formatter profile in `ide/eclipse-format.xml` (Quarkus style) with Quarkus import ordering.

- By default, the build auto-formats Java sources at `process-sources`; use `./mvnw -Dno-format ...` to validate instead of rewriting files (CI does this).
- `./mvnw spotless:apply` formats all modules explicitly; `./mvnw spotless:check` only verifies.
- Each clone needs the pre-push hook installed once: `./mvnw spotless:install-git-pre-push-hook`. On push it runs `spotless:check`, auto-applies fixes if needed, and aborts the push so you can commit the formatted files.

## Test prerequisites & quirks

- **`runtime` tests**: plain JUnit against `FakeKvBucket` — no Docker or Quarkus runtime needed.
- **`deployment` & `integration-tests`**: require a running **Docker** daemon for the NATS JetStream dev service. Dev-service containers persist across runs, so every test must clear its bucket in `@BeforeEach` (`invalidateAll()` or HTTP `DELETE` in ITs).
- **`deployment/pom.xml` Surefire split**: `@QuarkusTest` and `QuarkusExtensionTest` cannot share a JVM fork, so Surefire runs two separate executions:
  - `default-test`: `**/NatsCache*Test.java` (`@QuarkusTest`)
  - `extension-scenario-tests`: `**/Bucket*Test.java` (`QuarkusExtensionTest` + `BucketCollisionValidatorTest`)
  - Any new test class in `deployment/` that does not match one of those two globs will be silently skipped.
- **`QuarkusExtensionTest` classloader (`BucketCollisionTestBase`)**: test classes reload in the application classloader, so shared helpers must live in a superclass (`BucketCollisionTestBase`) and fixture beans must be added as compiled classes, not `.java` sources.
- **Silent Caffeine fallback**: missing `quarkus.cache.type=nats` (or `quarkus.cache.<name>.type=nats`) falls back to Caffeine and most tests still pass. Keep `NatsKvCacheNativeIT#backendIsTheNatsKvCache` passing when touching wiring.
- **IT harness (`NatsKvCacheNativeIT`)**: `@QuarkusIntegrationTest` has no CDI injection; it drives the built jar/native runner over HTTP via `CacheSmokeResource` on `quarkus.http.test-port` (default `8081`).

## Toolchain, CI & POM gotchas

- **Java 21 target vs JDK 25 devcontainer**: `pom.xml` pins `<maven.compiler.release>21</maven.compiler.release>` (Quarkus 4 requirement) and `.github/workflows/build.yml` builds mainline on Temurin 21 (the `3.40.x` maintenance line still builds on 17), while `.devcontainer/devcontainer.json` ships Mandrel JDK 25. Keep target at 21 on the mainline unless deliberately migrating.
- **CodeQL (`codeql.yml`)**: uses `build-mode: none` (source scan only, no Maven compilation).
- **Standalone parent POM**: root `pom.xml` deliberately does **not** inherit `io.quarkus:quarkus-extensions-parent` (its grandparent imports `quarkus-bom:${project.version}`, breaking resolution against `999-SNAPSHOT`). Keep the standalone parent and explicit `quarkus-bom` import.
- **Project version**: POMs use `999-SNAPSHOT` (Quarkiverse convention); `README.md` shows the first Quarkus 4 release, `2.0.0` (the `3.40.x` maintenance line publishes `1.0.x` — see `docs/release-policy.md`).
- **Unmanaged pins & Dependabot**: `quarkus-nats-jetstream-client` and `assertj-core` are not in `quarkus-bom` and are pinned in root `pom.xml`. `.github/dependabot.yml` ignores major updates (`version-update:semver-major`) for `io.quarkus:*` and `io.quarkiverse.reactivemessaging.nats-jetstream:*` on mainline; a separate `3.40.x` `target-branch` entry caps those dependencies at the 3.40 line via `versions: ["[3.41,)"]` alone (no `update-types` condition — Dependabot ignore conditions are conjunctive).
- **Jackson 3 dependency (`runtime/pom.xml`, `TypedJson`)**: the typed JSON bridge uses Jackson 3 (`tools.jackson.*`) via `io.quarkus:quarkus-jackson`; Jackson 3 removed `DefaultTyping.EVERYTHING`, so `JacksonTypedJson` restores all-types behavior with a custom type-resolver builder. Keep `quarkus-jackson` rather than direct `com.fasterxml.jackson.*` dependencies unless redesigning the bridge.

## Architecture & design constraints

- **Configuration keys**:
  - Backend selector belongs to core Quarkus Cache: `quarkus.cache.type=nats` or `quarkus.cache.<name>.type=nats` (not `quarkus.cache.caches.<name>.type`).
  - Extension settings live under `quarkus.nats-cache.caches.<name>.{bucket,ttl,history}` and `quarkus.nats-cache.allowed-packages`.
  - Dotted cache names (e.g. `my.cache`) cannot be addressed by SmallRye per-name properties.
- **`runtime/`**:
  - `NatsCacheBuildRecorder`: captures `NatsCachesBuildTimeConfig` (`BUILD_AND_RUN_TIME_FIXED`) and application packages, creating one `CacheTypeAllowList` and one `TypedJson` (built from that allow-list) per app, shared by both codecs (do not convert to static/singletons — keeps multiple apps/restarts isolated). Resolves Quarkiverse `Client` from Arc.
  - `NatsKvCacheImpl`: cache policy only (no Quarkiverse or JNats imports). Features lazy one-shot bucket provisioning (`bucketReady`, cleared on failure for retry), per-encoded-key stampede protection via `StampedeProtection` (detached from caller cancellation via `.copy()`), sync loaders offloaded to `NatsCacheWorkers.EXECUTOR`, and fail-open reads/writes (except invalidations, which propagate failures).
  - `expiresAfter` overloads (`get`/`getAsync` with `Duration`) are on the `Cache` interface in Quarkus 4.0.2.1 (default methods) and implemented on `NatsKvCacheImpl` with the upstream signatures.
  - `kv/KvBucket` & `kv/QuarkiverseKvBucket`: sole NATS/JNats boundary. Translates miss-as-null -> `ReadEntry.miss()`, valueless entries -> `ReadEntry.unreadable()`, error `10071` (`JS_WRONG_LAST_SEQUENCE`) -> `CreateResult.ALREADY_CACHED`, TTL-less creates -> `MAX_TTL` (`Integer.MAX_VALUE` seconds; writes fail open if a pre-existing bucket disallows per-message TTL), purge markers -> 1s TTL with plain-purge fallback, and blocking `purgeAll()` -> `NatsCacheWorkers.EXECUTOR`.
  - `codec/`: `TypedJson` is the typed JSON bridge (private plain/typed Jackson 3 mapper split — typed JSON is used only for whole values, plain JSON for envelope/composite-key trees); codecs receive it from the recorder, and `TypedJson` translates Jackson failures into `TypedJsonException`. `KeyCodec` serializes keys to deterministic JSON + base64url (<=255 chars; special-cases `CompositeCacheKey` and reflects `DefaultCacheKey.cacheName`), memoizing round-trip checks per class; unordered `Set`/`Map` key shapes are rejected with `CacheKeyEncodingException` (only `LinkedHashSet`/`SortedSet` and `LinkedHashMap`/`SortedMap` are accepted). `ValueCodec` wraps values in `{"data": ...}` so cached-null results are stored as `{"data": null}`, and `decode` returns the value directly (`null` = cached-null result). Writes are create-only (first write wins; unreadable entries are purged before reload).
- **`deployment/`**:
  - `NatsCacheProcessor`: registers `DefaultCacheKey` fields plus all non-interface, non-annotation application classes for Jackson reflection whenever any cache is `nats`-typed; third-party key/value types still require `@RegisterForReflection` (and `quarkus.nats-cache.allowed-packages`).
  - `BucketCollisionValidator`: runs in `ValidationPhaseBuildItem` via `NatsCacheInfo.resolve`. Fails on derived bucket collisions unless *every* sharing cache explicitly sets `quarkus.nats-cache.caches.<name>.bucket`.

## Domain & workflow docs

- `GLOSSARY.md` defines canonical terms (`nats-typed cache`, `encoded key`, `envelope`, `cached-null result`, `unreadable entry`, `marker`, `limit marker`, `fail open`, `bucket collision`, etc.) — follow `docs/agents/domain.md` and avoid synonyms listed under `_Avoid_`.
- GitHub issue and label conventions (`gh` CLI, `Saphri/quarkus-nats-cache`) live in `docs/agents/issue-tracker.md` and `docs/agents/triage-labels.md`.
- `.opencode/` and `openspec/` are gitignored in `.gitignore`; never commit files from those directories.
