package io.quarkiverse.nats.cache.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.quarkiverse.nats.cache.runtime.codec.CacheTypeAllowList;
import io.quarkiverse.nats.cache.runtime.codec.KeyCodec;
import io.quarkiverse.nats.cache.runtime.codec.TypedJson;
import io.quarkiverse.nats.cache.runtime.codec.ValueCodec;
import io.quarkus.cache.CacheException;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import io.smallrye.mutiny.subscription.UniEmitter;

/**
 * Behaviour of the cache policy against an in-memory {@link FakeKvBucket}: fail-open reads and writes, create-only
 * writes, per-item expiration, invalidation, provisioning retry and stampede protection. No NATS server needed.
 */
class NatsKvCacheImplTest {

    /** One allow-list for the cache's codecs, as the recorder builds per application. */
    private static final CacheTypeAllowList JDK_ONLY = new CacheTypeAllowList(Set.of(), Set.of());
    /** One bridge for the cache's codecs, as the recorder builds per application. */
    private static final TypedJson TYPED_JSON = TypedJson.create(JDK_ONLY);
    private static final KeyCodec KEYS = new KeyCodec(TYPED_JSON);
    private static final ValueCodec VALUES = new ValueCodec(TYPED_JSON);

    private final FakeKvBucket fake = new FakeKvBucket();
    private final NatsKvCacheImpl cache = new NatsKvCacheImpl(
            NatsCacheInfo.of("test", Optional.empty(), Optional.empty(), 1), fake,
            KEYS, VALUES);

    private static <T> T await(Uni<T> uni) {
        return uni.await().atMost(Duration.ofSeconds(5));
    }

    @Test
    void unreachableServerFallsThroughToTheLoader() {
        fake.readsFail = true;
        fake.writesFail = true;
        assertThat(await(cache.<String, String> get("k", k -> "loaded"))).isEqualTo("loaded");
    }

    @Test
    void failedWriteStillReturnsTheLoadedValue() {
        fake.writesFail = true;
        assertThat(await(cache.<String, String> get("k", k -> "loaded"))).isEqualTo("loaded");
        assertThat(fake.entries).isEmpty();
    }

    @Test
    void undecodableEntryIsPurgedAndReplaced() {
        assertThat(await(cache.<String, String> get("k", k -> "first"))).isEqualTo("first");
        String stored = fake.entries.keySet().iterator().next();
        fake.entries.put(stored, "{\"data\":{\"@class\":\"com.example.Gadget\"}}".getBytes(StandardCharsets.UTF_8));

        assertThat(await(cache.<String, String> get("k", k -> "reloaded"))).isEqualTo("reloaded");
        assertThat(fake.purges).containsExactly(stored); // dropped first: entries are never overwritten in place
        assertThat(await(cache.<String, String> get("k", k -> "not called"))).isEqualTo("reloaded");
    }

    @Test
    void missLoadsAndStoresWithoutPurging() {
        AtomicInteger loads = new AtomicInteger();
        java.util.function.Function<String, String> loader = k -> {
            loads.incrementAndGet();
            return "loaded";
        };

        assertThat(await(cache.<String, String> get("k", loader))).isEqualTo("loaded");
        assertThat(fake.purges).isEmpty();
        assertThat(await(cache.<String, String> get("k", loader))).isEqualTo("loaded");
        assertThat(loads).hasValue(1);
    }

    @Test
    void foreignEnvelopeWithExtraMemberIsPurgedAndReloadedInsteadOfReturnedAsAHit() {
        String encoded = KEYS.encode("k");
        fake.entries.put(encoded, "{\"data\":null,\"foreign\":true}".getBytes(StandardCharsets.UTF_8));
        AtomicInteger loads = new AtomicInteger();

        assertThat(await(cache.<String, String> get("k", k -> {
            loads.incrementAndGet();
            return "reloaded";
        }))).isEqualTo("reloaded");
        assertThat(fake.purges).containsExactly(encoded);

        assertThat(await(cache.<String, String> get("k", k -> {
            loads.incrementAndGet();
            return "not called";
        }))).isEqualTo("reloaded");
        assertThat(loads).hasValue(1);
    }

    @Test
    void cachedNullResultSuppressesTheLoader() {
        AtomicInteger loads = new AtomicInteger();
        java.util.function.Function<String, String> loader = k -> {
            loads.incrementAndGet();
            return null;
        };

        assertThat(await(cache.<String, String> get("k", loader))).isNull();
        assertThat(await(cache.<String, String> get("k", loader))).isNull();

        assertThat(loads).hasValue(1);
        assertThat(fake.entries).containsOnlyKeys(KEYS.encode("k"));
        assertThat(fake.entries.values()).allSatisfy(
                v -> assertThat(new String(v, StandardCharsets.UTF_8)).isEqualTo("{\"data\":null}"));
    }

    @Test
    void unreadableEntryIsPurgedBeforeItsReload() {
        String stored = KEYS.encode("k");
        fake.plantUnreadable(stored);

        assertThat(await(cache.<String, String> get("k", k -> "reloaded"))).isEqualTo("reloaded");
        assertThat(fake.purges).containsExactly(stored); // dropped first: entries are never overwritten in place
        assertThat(await(cache.<String, String> get("k", k -> "not called"))).isEqualTo("reloaded");
    }

    @Test
    void concurrentMissesShareOneLoaderAndStorePipeline() {
        AtomicInteger loads = new AtomicInteger();
        UniEmitter<? super String>[] emitter = new UniEmitter[1];

        java.util.function.Function<String, Uni<String>> loader = k -> {
            loads.incrementAndGet();
            return Uni.createFrom().<String> emitter(e -> emitter[0] = e);
        };
        Uni<String> first = cache.getAsync("hot", loader);
        Uni<String> second = cache.getAsync("hot", loader);

        UniAssertSubscriber<String> firstSubscriber = first.subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        UniAssertSubscriber<String> secondSubscriber = second.subscribe()
                .withSubscriber(UniAssertSubscriber.create());

        emitter[0].complete("value");
        firstSubscriber.awaitItem(Duration.ofSeconds(5)).assertItem("value");
        secondSubscriber.awaitItem(Duration.ofSeconds(5)).assertItem("value");
        assertThat(loads).hasValue(1);
        assertThat(fake.entries).containsOnlyKeys(KEYS.encode("hot"));
    }

    @Test
    void expiresAfterIsWrittenAsAPerMessageTtl() {
        assertThat(await(cache.<String, String> get("k", k -> "loaded", Duration.ofMinutes(5)))).isEqualTo("loaded");
        assertThat(await(cache.<String, String> get("plain", k -> "loaded"))).isEqualTo("loaded");

        // No expiresAfter → no per-item TTL at the seam (the adapter decides how to write that).
        assertThat(fake.createTtls).containsExactly(Duration.ofMinutes(5), null);
        assertThat(fake.entries.values()).allSatisfy(v -> assertThat(VALUES.decode(v)).isEqualTo("loaded"));
    }

    @Test
    void anEntryCachedByAnotherWriterIsNotOverwritten() {
        // Another instance cached the key between this instance's miss and its write: first write wins, and the
        // loaded value is still returned.
        assertThat(await(cache.<String, String> get("k", k -> "first"))).isEqualTo("first");
        byte[] stored = fake.entries.values().iterator().next();
        fake.readsFail = true; // force this instance down the miss → load → create path

        assertThat(await(cache.<String, String> get("k", k -> "second"))).isEqualTo("second");
        assertThat(fake.entries.values()).containsExactly(stored);
    }

    @Test
    void expiresAfterBeyondTheClientLimitIsCapped() {
        assertThat(NatsKvCacheImpl.messageTtlOf(Duration.ofDays(30))).isEqualTo(Duration.ofDays(30));
        assertThat(NatsKvCacheImpl.messageTtlOf(Duration.ofSeconds(Long.MAX_VALUE)))
                .isEqualTo(Duration.ofSeconds(Integer.MAX_VALUE));
        assertThat(NatsKvCacheImpl.messageTtlOf(null)).isNull();
    }

    @Test
    void invalidatePurgesTheKey() {
        await(cache.<String, String> get("k", k -> "v"));
        await(cache.invalidate("k"));

        assertThat(fake.entries).isEmpty();
        assertThat(fake.purges).containsExactly(KEYS.encode("k"));
    }

    @Test
    void invalidateAllPurgesTheWholeBucket() {
        await(cache.<String, String> get("a", k -> "1"));
        await(cache.<String, String> get("b", k -> "2"));

        await(cache.invalidateAll());

        assertThat(fake.entries).isEmpty();
        assertThat(fake.purgeAlls).hasValue(1);
    }

    @Test
    void invalidateAllFailsWhenProvisioningFails() {
        fake.provisionFails = true;

        assertThatThrownBy(() -> await(cache.invalidateAll())).hasMessageContaining("connection lost");
        assertThat(fake.purgeAlls).hasValue(0); // never purges a bucket that may not exist
    }

    @Test
    void invalidateAllFailsWhenThePurgeFails() {
        fake.purgeAllFails = true;

        assertThatThrownBy(() -> await(cache.invalidateAll())).isInstanceOf(CacheException.class);
    }

    @Test
    void invalidateIfPurgesTheMatchingKeys() {
        await(cache.<String, String> get("keep", k -> "1"));
        await(cache.<String, String> get("drop-1", k -> "2"));
        await(cache.<String, String> get("drop-2", k -> "3"));

        await(cache.invalidateIf(k -> ((String) k).startsWith("drop")));

        assertThat(fake.purges).containsExactlyInAnyOrder(KEYS.encode("drop-1"), KEYS.encode("drop-2"));
        assertThat(fake.entries).containsOnlyKeys(KEYS.encode("keep"));
    }

    @Test
    void invalidateIfSkipsStoredKeysThatCannotBeDecoded() {
        await(cache.<String, String> get("drop", k -> "1"));
        fake.entries.put("not a codec key", "{\"data\":\"foreign\"}".getBytes(StandardCharsets.UTF_8));

        await(cache.invalidateIf(k -> true));

        assertThat(fake.purges).containsExactly(KEYS.encode("drop"));
        assertThat(fake.entries).containsOnlyKeys("not a codec key");
    }

    @Test
    void provisioningIsRetriedOnTheNextOperationAfterAFailure() {
        fake.provisionFails = true;
        // Fails open: the loaded value is still returned.
        assertThat(await(cache.<String, String> get("k", k -> "loaded"))).isEqualTo("loaded");
        assertThat(fake.provisions).hasValue(1);

        fake.provisionFails = false;
        await(cache.invalidate("k"));
        assertThat(fake.provisions).hasValue(2);

        await(cache.invalidate("k"));
        assertThat(fake.provisions).hasValue(2); // a successful provisioning is memoized
    }

    @Test
    void nonPositiveExpiresAfterIsRejected() {
        assertThatThrownBy(() -> cache.get("k", k -> "v", Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> cache.get("k", k -> "v", Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
