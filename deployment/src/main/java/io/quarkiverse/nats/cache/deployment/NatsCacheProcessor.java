package io.quarkiverse.nats.cache.deployment;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.jboss.jandex.ClassInfo;

import io.quarkiverse.nats.cache.runtime.NatsCacheBuildRecorder;
import io.quarkiverse.nats.cache.runtime.NatsCachesBuildTimeConfig;
import io.quarkus.arc.deployment.IgnoreSplitPackageBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem;
import io.quarkus.cache.CacheManagerInfo;
import io.quarkus.cache.DefaultCacheKey;
import io.quarkus.cache.deployment.CacheNamesBuildItem;
import io.quarkus.cache.runtime.CacheBuildConfig;
import io.quarkus.core.deployment.service.ServiceRegistrar;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.ApplicationIndexBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;

/**
 * Deployment build steps for the NATS KV cache backend.
 *
 * <p>
 * Registers the backend as a named {@link CacheManagerInfo} service through the Quarkus 4
 * {@link ServiceRegistrar}; plain build steps handle native-image reflection and build-time validation.
 */
public class NatsCacheProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("nats-cache");
    }

    /**
     * Suppresses Arc's split-package warning for {@code io.quarkus.cache}. Quarkus 4 splits that package across
     * {@code quarkus-cache-api} (API) and {@code quarkus-cache} (runtime), which are always present together
     * whenever this extension is installed; the class sets are disjoint, so the warning is spurious and there is
     * nothing this extension can do about the upstream layout. Only the exact package is excluded, not
     * {@code io.quarkus.cache.*}: subpackages such as {@code io.quarkus.cache.runtime} come from a single archive
     * and should still be flagged if they ever split.
     */
    @BuildStep
    IgnoreSplitPackageBuildItem ignoreQuarkusCacheSplitPackage() {
        return new IgnoreSplitPackageBuildItem(List.of("io.quarkus.cache"));
    }

    /**
     * Registers the NATS KV backend under cache type {@code nats}. The core cache manager considers named
     * {@link CacheManagerInfo} services and selects this one only for caches whose resolved type is {@code nats},
     * so it coexists with Caffeine.
     *
     * <p>
     * The application's packages are handed to the recorder for the codec type allow-list: stored entries may
     * only name classes from them (plus the JDK value types and {@code quarkus.nats-cache.allowed-packages}),
     * never an arbitrary class on the classpath. The recorder builds the allow-list together with the caches, so
     * it is in place before any cache operation can decode an entry.
     *
     * <p>
     * {@link ServiceRegistrar#aliasRecorderValue(Class, String, Object)} bridges the recorder-produced
     * {@link CacheManagerInfo} into Quarkus 4's service registry.
     */
    @BuildStep
    @Record(value = ExecutionTime.RUNTIME_INIT)
    @SuppressWarnings("deprecation")
    void cacheManagerInfo(ApplicationIndexBuildItem appIndex, NatsCacheBuildRecorder recorder,
            ServiceRegistrar serviceRegistrar) {
        Set<String> packages = new TreeSet<>();
        for (ClassInfo appClass : appIndex.getIndex().getKnownClasses()) {
            String pkg = appClass.name().packagePrefix();
            if (pkg != null) {
                packages.add(pkg);
            }
        }
        serviceRegistrar.aliasRecorderValue(CacheManagerInfo.class, NatsCacheBuildRecorder.CACHE_TYPE,
                recorder.getCacheManagerSupplier(packages));
    }

    /**
     * Native-image reflection for the codec (design D8).
     *
     * <p>
     * {@code KeyCodec} reads the private {@code cacheName} field of {@link DefaultCacheKey} reflectively.
     *
     * <p>
     * Cached values are arbitrary application types whose exact runtime class is only known at run time, so the
     * typed JSON bridge may need reflection to reconstruct them. Quarkus only auto-registers types it can infer
     * statically (e.g. REST method signatures), so an unregistered POJO would silently serialize to an empty
     * object in native mode. We therefore register every <em>application</em> class (constructors, methods and
     * fields) for reflection whenever at least one {@code nats}-typed cache exists. Third-party library types
     * still need explicit registration ({@code @RegisterForReflection} or config), like any other dynamic JSON
     * usage in native mode.
     */
    @BuildStep
    void nativeImage(ApplicationIndexBuildItem appIndex, CacheNamesBuildItem cacheNames,
            CacheBuildConfig cacheBuildConfig, BuildProducer<ReflectiveClassBuildItem> producer) {
        producer.produce(ReflectiveClassBuildItem.builder(DefaultCacheKey.class)
                .reason(getClass().getName())
                .fields(true)
                .build());

        Set<String> names = cacheNames.getNames();
        boolean hasNatsCache = names.stream()
                .anyMatch(n -> NatsCacheBuildRecorder.CACHE_TYPE.equals(BucketCollisionValidator.typeOf(n, cacheBuildConfig)));
        if (!hasNatsCache) {
            return; // no nats-backed cache: nothing is (de)serialized by the codec
        }
        for (ClassInfo appClass : appIndex.getIndex().getKnownClasses()) {
            // Interfaces and annotations cannot be reconstructed from a stored runtime type id; registering
            // them only bloats the native image.
            if (appClass.isInterface() || appClass.isAnnotation()) {
                continue;
            }
            producer.produce(ReflectiveClassBuildItem.builder(appClass.name().toString())
                    .reason("quarkus-nats-cache: cached values are arbitrary application types, "
                            + "reconstructed reflectively by the typed JSON bridge")
                    .constructors(true)
                    .methods(true)
                    .fields(true)
                    .build());
        }
    }

    /**
     * Build-time bucket validation (design D8): every {@code nats}-typed cache is resolved exactly as the runtime
     * recorder resolves it, so an invalid explicit bucket name or history fails the build. Two caches that would end
     * up on the same bucket because of the default name-to-bucket derivation also fail the build, naming both caches
     * and pointing at the explicit bucket property. Deliberate sharing via explicit {@code bucket=} values is allowed.
     *
     * <p>
     * Reported as Quarkus validation errors (standard diagnostics, grouped with any other validation
     * failure) instead of a raw {@code DeploymentException}; producing build items also keeps this step in
     * the build graph without an artificial always-run marker.
     */
    @BuildStep
    void validateBucketCollisions(CacheNamesBuildItem cacheNames, CacheBuildConfig cacheBuildConfig,
            NatsCachesBuildTimeConfig natsConfig,
            BuildProducer<ValidationPhaseBuildItem.ValidationErrorBuildItem> validationErrors) {
        for (String message : BucketCollisionValidator.validate(cacheNames.getNames(), cacheBuildConfig, natsConfig)) {
            validationErrors.produce(new ValidationPhaseBuildItem.ValidationErrorBuildItem(new IllegalStateException(message)));
        }
    }
}
