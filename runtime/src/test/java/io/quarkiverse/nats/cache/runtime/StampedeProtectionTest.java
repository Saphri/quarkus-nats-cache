package io.quarkiverse.nats.cache.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import io.smallrye.mutiny.subscription.Cancellable;
import io.smallrye.mutiny.subscription.UniEmitter;

/** Rules of stampede protection, tested without cache policy, codecs or bucket stand-ins. */
class StampedeProtectionTest {

    private final StampedeProtection stampede = new StampedeProtection();

    @Test
    void concurrentCallersOfOneKeyShareASingleLoad() {
        AtomicInteger loads = new AtomicInteger();
        UniEmitter<? super String>[] emitter = new UniEmitter[1];
        Supplier<Uni<String>> loader = () -> {
            loads.incrementAndGet();
            return Uni.createFrom().emitter(e -> emitter[0] = e);
        };

        UniAssertSubscriber<String> winner = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        UniAssertSubscriber<String> waiter = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());

        emitter[0].complete("value");
        winner.awaitItem(Duration.ofSeconds(5)).assertItem("value");
        waiter.awaitItem(Duration.ofSeconds(5)).assertItem("value");
        assertThat(loads).hasValue(1);
    }

    @Test
    void differentKeysLoadIndependently() {
        AtomicInteger loads = new AtomicInteger();
        UniEmitter<? super String>[] a = new UniEmitter[1];
        UniEmitter<? super String>[] b = new UniEmitter[1];

        UniAssertSubscriber<String> first = stampede.load("a", () -> {
            loads.incrementAndGet();
            return Uni.createFrom().<String> emitter(e -> a[0] = e);
        }).subscribe().withSubscriber(UniAssertSubscriber.create());
        UniAssertSubscriber<String> second = stampede.load("b", () -> {
            loads.incrementAndGet();
            return Uni.createFrom().<String> emitter(e -> b[0] = e);
        }).subscribe().withSubscriber(UniAssertSubscriber.create());

        b[0].complete("b-value");
        second.awaitItem(Duration.ofSeconds(5)).assertItem("b-value");
        assertThat(first).isNotNull();

        a[0].complete("a-value");
        first.awaitItem(Duration.ofSeconds(5)).assertItem("a-value");
        assertThat(loads).hasValue(2);
    }

    @Test
    void cancellingWinnerDoesNotStrandWaiter() {
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger cancellations = new AtomicInteger();
        UniEmitter<? super String>[] emitter = new UniEmitter[1];
        Supplier<Uni<String>> loader = () -> {
            loads.incrementAndGet();
            return Uni.createFrom().<String> emitter(e -> emitter[0] = e)
                    .onCancellation().invoke(cancellations::incrementAndGet);
        };

        UniAssertSubscriber<String> winner = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        UniAssertSubscriber<String> waiter = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        winner.cancel();

        emitter[0].complete("value");
        waiter.awaitItem(Duration.ofSeconds(5)).assertItem("value");
        assertThat(loads).hasValue(1);
        assertThat(cancellations).hasValue(0);
    }

    @Test
    void cancellingWaiterDoesNotAffectOtherCallers() {
        UniEmitter<? super String>[] emitter = new UniEmitter[1];
        UniAssertSubscriber<String> winner = stampede.load("key", () -> Uni.createFrom().<String> emitter(e -> emitter[0] = e))
                .subscribe().withSubscriber(UniAssertSubscriber.create());
        Cancellable waiter = stampede.load("key", () -> Uni.createFrom().item("unused")).subscribe().with(v -> {
        });
        waiter.cancel();

        emitter[0].complete("value");
        winner.awaitItem(Duration.ofSeconds(5)).assertItem("value");
    }

    @Test
    void failurePropagatesAndLaterCallRetries() {
        AtomicInteger loads = new AtomicInteger();
        UniEmitter<? super String>[] emitter = new UniEmitter[1];
        Supplier<Uni<String>> loader = () -> {
            loads.incrementAndGet();
            return Uni.createFrom().emitter(e -> emitter[0] = e);
        };

        UniAssertSubscriber<String> winner = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        UniAssertSubscriber<String> waiter = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        IllegalStateException failure = new IllegalStateException("loader failed");
        emitter[0].fail(failure);

        winner.awaitFailure(Duration.ofSeconds(5)).assertFailedWith(IllegalStateException.class, "loader failed");
        waiter.awaitFailure(Duration.ofSeconds(5)).assertFailedWith(IllegalStateException.class, "loader failed");
        Supplier<Uni<String>> retry = () -> {
            loads.incrementAndGet();
            return Uni.createFrom().item("retry");
        };
        assertThat(await(stampede.load("key", retry))).isEqualTo("retry");
        assertThat(loads).hasValue(2);
    }

    @Test
    void settledLoadIsNotReused() {
        AtomicInteger loads = new AtomicInteger();
        Supplier<Uni<String>> loader = () -> Uni.createFrom().item(() -> {
            loads.incrementAndGet();
            return "value";
        });

        assertThat(await(stampede.load("key", loader))).isEqualTo("value");
        assertThat(await(stampede.load("key", loader))).isEqualTo("value");
        assertThat(loads).hasValue(2);
    }

    @Test
    void nullOutcomeIsShared() {
        AtomicInteger loads = new AtomicInteger();
        UniEmitter<? super String>[] emitter = new UniEmitter[1];
        Supplier<Uni<String>> loader = () -> {
            loads.incrementAndGet();
            return Uni.createFrom().emitter(e -> emitter[0] = e);
        };

        UniAssertSubscriber<String> winner = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        UniAssertSubscriber<String> waiter = stampede.load("key", loader).subscribe()
                .withSubscriber(UniAssertSubscriber.create());
        emitter[0].complete(null);

        winner.awaitItem(Duration.ofSeconds(5)).assertItem(null);
        waiter.awaitItem(Duration.ofSeconds(5)).assertItem(null);
        assertThat(loads).hasValue(1);
    }

    private static <T> T await(Uni<T> uni) {
        return uni.await().atMost(Duration.ofSeconds(5));
    }
}
