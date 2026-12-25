package io.quarkiverse.nats.cache.runtime;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;

/**
 * Stampede protection: concurrent loads of one encoded key share a single supplier execution and its outcome.
 *
 * <p>
 * State is scoped to each instance (no static state); the module knows nothing about entries, codecs, buckets or
 * TTLs. Loads are coalesced per encoded key, so distinct encoded keys load independently.
 */
final class StampedeProtection {

    /** Pending outcome per encoded key. Removed before it settles, so settled loads are never reused. */
    private final Map<String, CompletableFuture<Object>> pendingLoads = new ConcurrentHashMap<>();

    /**
     * Runs {@code loader} once for concurrent callers of {@code encodedKey} and shares its outcome. The returned
     * {@link Uni} is lazy until subscribed.
     */
    <V> Uni<V> load(String encodedKey, Supplier<Uni<V>> loader) {
        Objects.requireNonNull(encodedKey, "encodedKey must not be null");
        Objects.requireNonNull(loader, "loader must not be null");
        return Uni.createFrom().deferred(() -> {
            CompletableFuture<Object> pending = new CompletableFuture<>();
            CompletableFuture<Object> shared = pendingLoads.putIfAbsent(encodedKey, pending);
            if (shared == null) {
                // Winner: run the load detached from any caller's subscription, so that cancelling one caller
                // (client disconnect, upstream timeout) never cancels the shared load or strands the waiters.
                // The map entry is removed before the future settles, so a settled future is never handed out.
                shared = pending;
                Uni.createFrom().deferred(() -> loader.get())
                        .subscribe().with(
                                value -> {
                                    pendingLoads.remove(encodedKey, pending);
                                    pending.complete(value); // may be null (cached-null result): waiters get a null item
                                },
                                failure -> {
                                    pendingLoads.remove(encodedKey, pending);
                                    pending.completeExceptionally(failure);
                                });
            }
            // Every caller (winner included) awaits a copy: Mutiny cancels the CompletableFuture it subscribes to
            // when the subscriber cancels, and that must only ever affect this caller.
            return Uni.createFrom().completionStage(shared.copy()).map(o -> (V) o);
        });
    }
}
