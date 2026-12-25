package io.quarkiverse.nats.cache.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.jboss.jandex.Index;
import org.junit.jupiter.api.Test;

import io.quarkus.cache.DefaultCacheKey;
import io.quarkus.cache.deployment.CacheNamesBuildItem;
import io.quarkus.cache.runtime.CacheBuildConfig;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.builditem.ApplicationIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;

class BucketNativeReflectionTest {

    @Test
    void natsCacheRegistersDefaultKeyAndConcreteApplicationTypes() throws IOException {
        List<ReflectiveClassBuildItem> registrations = registrations(
                Set.of("orders"), config("nats", Map.of()), ApplicationValue.class, ApplicationContract.class,
                ApplicationMarker.class);

        ReflectiveClassBuildItem defaultKey = registrationFor(registrations, DefaultCacheKey.class.getName());
        assertThat(defaultKey.isFields()).isTrue();

        ReflectiveClassBuildItem applicationValue = registrationFor(registrations, ApplicationValue.class.getName());
        assertThat(applicationValue.isConstructors()).isTrue();
        assertThat(applicationValue.isMethods()).isTrue();
        assertThat(applicationValue.isFields()).isTrue();
        assertThat(registrations).noneMatch(item -> item.getClassNames().contains(ApplicationContract.class.getName()));
        assertThat(registrations).noneMatch(item -> item.getClassNames().contains(ApplicationMarker.class.getName()));
    }

    @Test
    void applicationTypesAreNotRegisteredWhenNoCacheUsesNats() throws IOException {
        List<ReflectiveClassBuildItem> registrations = registrations(
                Set.of("orders"), config("caffeine", Map.of()), ApplicationValue.class);

        assertThat(registrations).anySatisfy(item -> {
            assertThat(item.getClassNames()).containsExactly(DefaultCacheKey.class.getName());
            assertThat(item.isFields()).isTrue();
        });
        assertThat(registrations).noneMatch(item -> item.getClassNames().contains(ApplicationValue.class.getName()));
    }

    @Test
    void namedNatsCacheRegistersApplicationTypesAlongsideOtherBackends() throws IOException {
        List<ReflectiveClassBuildItem> registrations = registrations(
                Set.of("orders", "local"), config("caffeine", Map.of("orders", "nats")), ApplicationValue.class);

        assertThat(registrations)
                .anySatisfy(item -> assertThat(item.getClassNames()).contains(ApplicationValue.class.getName()));
    }

    private static List<ReflectiveClassBuildItem> registrations(Set<String> cacheNames, CacheBuildConfig config,
            Class<?>... applicationClasses) throws IOException {
        List<ReflectiveClassBuildItem> registrations = new ArrayList<>();
        BuildProducer<ReflectiveClassBuildItem> producer = registrations::add;
        new NatsCacheProcessor().nativeImage(new ApplicationIndexBuildItem(Index.of(applicationClasses)),
                new CacheNamesBuildItem(cacheNames), config, producer);
        return registrations;
    }

    private static ReflectiveClassBuildItem registrationFor(List<ReflectiveClassBuildItem> registrations, String className) {
        return registrations.stream()
                .filter(item -> item.getClassNames().contains(className))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No reflection registration for " + className));
    }

    private static CacheBuildConfig config(String defaultType, Map<String, String> typesByCache) {
        Map<String, CacheBuildConfig.CacheTypeBuildConfig> overrides = new HashMap<>();
        typesByCache.forEach((name, type) -> overrides.put(name, () -> type));
        return new CacheBuildConfig() {
            @Override
            public String type() {
                return defaultType;
            }

            @Override
            public Map<String, CacheTypeBuildConfig> cacheTypeByName() {
                return overrides;
            }
        };
    }

    private record ApplicationValue(String value) {
    }

    private interface ApplicationContract {
    }

    private @interface ApplicationMarker {
    }
}
