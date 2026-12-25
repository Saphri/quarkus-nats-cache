package io.quarkiverse.nats.cache.runtime.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import io.quarkus.cache.CompositeCacheKey;
import io.quarkus.cache.DefaultCacheKey;

class KeyCodecTest {

    // In an application the recorder allows the application's packages; here, the fixtures'.
    private final KeyCodec codec = new KeyCodec(TypedJson.create(
            new CacheTypeAllowList(java.util.Set.of(KeyCodecTest.class.getPackageName()), java.util.Set.of())));

    // --- key fixtures -------------------------------------------------------

    public static final class Point {
        private int x;
        private int y;

        public Point() {
        }

        public Point(int x, int y) {
            this.x = x;
            this.y = y;
        }

        public int getX() {
            return x;
        }

        public void setX(int x) {
            this.x = x;
        }

        public int getY() {
            return y;
        }

        public void setY(int y) {
            this.y = y;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;
            if (!(o instanceof Point))
                return false;
            Point point = (Point) o;
            return x == point.x && y == point.y;
        }

        @Override
        public int hashCode() {
            return 31 * x + y;
        }
    }

    /** Two distinct key classes that both report the same {@code toString()} ("K"). */
    public static final class KeyA {
        private String v;

        public KeyA() {
        }

        public KeyA(String v) {
            this.v = v;
        }

        public String getV() {
            return v;
        }

        public void setV(String v) {
            this.v = v;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof KeyA && java.util.Objects.equals(v, ((KeyA) o).v);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(v);
        }

        @Override
        public String toString() {
            return "K";
        }
    }

    public static final class KeyB {
        private int n;

        public KeyB() {
        }

        public KeyB(int n) {
            this.n = n;
        }

        public int getN() {
            return n;
        }

        public void setN(int n) {
            this.n = n;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof KeyB && n == ((KeyB) o).n;
        }

        @Override
        public int hashCode() {
            return n;
        }

        @Override
        public String toString() {
            return "K";
        }
    }

    public static final class ScaledKey {
        private BigDecimal amount;

        public ScaledKey() {
        }

        public ScaledKey(BigDecimal amount) {
            this.amount = amount;
        }

        public BigDecimal getAmount() {
            return amount;
        }

        public void setAmount(BigDecimal amount) {
            this.amount = amount;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof ScaledKey && java.util.Objects.equals(amount, ((ScaledKey) o).amount);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(amount);
        }
    }

    /** Serialization fails deterministically, so this class cannot be used as a cache key. */
    public static final class UnserializableKey {
        public String getValue() {
            throw new IllegalStateException("not serializable");
        }
    }

    // --- round-trips ---------------------------------------------------------

    @Test
    void stringKeysRoundTrip() {
        for (String key : new String[] { "simple", "with spaces", "unicode-ümlauts-日本語", "" }) {
            assertThat(codec.decode(codec.encode(key))).isEqualTo(key);
        }
    }

    @Test
    void numericAndBooleanKeysRoundTrip() {
        assertThat(codec.decode(codec.encode(42))).isEqualTo(42).isInstanceOf(Integer.class);
        assertThat(codec.decode(codec.encode(42L))).isEqualTo(42L).isInstanceOf(Long.class);
        assertThat(codec.decode(codec.encode(1.5d))).isEqualTo(1.5d).isInstanceOf(Double.class);
        assertThat(codec.decode(codec.encode(Boolean.TRUE))).isEqualTo(Boolean.TRUE);
    }

    @Test
    void longAndIntegerKeysDoNotCollide() {
        // Same numeric value, different Java types: encodings must differ (Long is type-wrapped).
        String encodedInt = codec.encode(42);
        String encodedLong = codec.encode(42L);
        assertThat(encodedLong).isNotEqualTo(encodedInt);
        assertThat(codec.decode(encodedInt)).isInstanceOf(Integer.class);
        assertThat(codec.decode(encodedLong)).isInstanceOf(Long.class);
    }

    @Test
    void bigDecimalKeysPreserveScale() {
        BigDecimal key = new BigDecimal("1.50");

        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isInstanceOf(BigDecimal.class).isEqualTo(key);
        assertThat(((BigDecimal) decoded).scale()).isEqualTo(2);
    }

    @Test
    void pojoKeysPreserveBigDecimalScale() {
        ScaledKey key = new ScaledKey(new BigDecimal("1.50"));
        String encoded = codec.encode(key);

        Object decoded = codec.decode(encoded);
        assertThat(decoded).isInstanceOf(ScaledKey.class).isEqualTo(key);
        assertThat(((ScaledKey) decoded).getAmount().scale()).isEqualTo(2);
    }

    @Test
    void equalKeyInstancesEncodeDeterministically() {
        assertThat(codec.encode(new Point(1, 2))).isEqualTo(codec.encode(new Point(1, 2)));
        assertThat(codec.encode(new String("same"))).isEqualTo(codec.encode(new String("same")));
        assertThat(codec.encode(new ScaledKey(new BigDecimal("1.50"))))
                .isEqualTo(codec.encode(new ScaledKey(new BigDecimal("1.50"))));
    }

    @Test
    void pojoKeysRoundTripWithoutRegistration() {
        Point key = new Point(1, 2);
        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isInstanceOf(Point.class).isEqualTo(key);
    }

    @Test
    void distinctKeysWithEqualToStringDoNotCollide() {
        KeyA a = new KeyA("alpha");
        KeyB b = new KeyB(7);
        assertThat(a.toString()).isEqualTo(b.toString()); // the trap: identical toString()

        String encodedA = codec.encode(a);
        String encodedB = codec.encode(b);
        assertThat(encodedA).isNotEqualTo(encodedB);

        assertThat(codec.decode(encodedA)).isEqualTo(a).isInstanceOf(KeyA.class);
        assertThat(codec.decode(encodedB)).isEqualTo(b).isInstanceOf(KeyB.class);
    }

    @Test
    void compositeKeysWithHeterogeneousElementsRoundTripDeterministically() {
        CompositeCacheKey key = new CompositeCacheKey(new K1(1), new K2(9));
        String firstEncoding = codec.encode(key);
        String secondEncoding = codec.encode(new CompositeCacheKey(new K1(1), new K2(9)));

        assertThat(secondEncoding).isEqualTo(firstEncoding);
        Object decoded = codec.decode(firstEncoding);
        assertThat(decoded).isInstanceOf(CompositeCacheKey.class);
        assertThat(decoded).isEqualTo(key);
    }

    @Test
    void compositeKeysWithPojoElementsRoundTrip() {
        // Compact top-level element types so the encoded key stays within the 255-char NATS limit while still
        // exercising POJO elements that need no Jackson registration and must keep their exact runtime class.
        CompositeCacheKey key = new CompositeCacheKey(new K1(1), new K2(9));
        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isEqualTo(key);
        assertThat(((CompositeCacheKey) decoded).getKeyElements()[0]).isInstanceOf(K1.class).isEqualTo(new K1(1));
        assertThat(((CompositeCacheKey) decoded).getKeyElements()[1]).isInstanceOf(K2.class).isEqualTo(new K2(9));
    }

    @Test
    void compositeKeysWithNullElementsRoundTrip() {
        CompositeCacheKey key = new CompositeCacheKey(null, "fallback");
        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isInstanceOf(CompositeCacheKey.class);
        assertThat(decoded).isEqualTo(key);
        assertThat(((CompositeCacheKey) decoded).getKeyElements()).containsExactly(null, "fallback");
    }

    @Test
    void unorderedCollectionsAreRejectedAsCacheKeys() {
        assertThatThrownBy(() -> codec.encode(new HashSet<>(Set.of("a", "b"))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered")
                .hasMessageContaining(HashSet.class.getName());

        assertThatThrownBy(() -> codec.encode(new HashMap<>(Map.of("a", 1, "b", 2))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered")
                .hasMessageContaining(HashMap.class.getName());

        assertThatThrownBy(() -> codec.encode(Map.of("a", 1, "b", 2)))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered");

        assertThatThrownBy(() -> codec.encode(new CompositeCacheKey("prefix", Set.of("a", "b"))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered");

        assertThatThrownBy(() -> codec.encode(new CollectionKey(new HashSet<>(Set.of("a", "b")))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered");
    }

    @Test
    void unorderedCollectionsNestedInOptionalAreRejected() {
        assertThatThrownBy(() -> codec.encode(Optional.of(new HashSet<>(Set.of("a", "b")))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered")
                .hasMessageContaining(HashSet.class.getName());

        assertThatThrownBy(() -> codec.encode(Optional.of(new HashMap<>(Map.of("a", 1, "b", 2)))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered")
                .hasMessageContaining(HashMap.class.getName());
    }

    @Test
    void unorderedCollectionsNestedInAtomicReferenceAreRejected() {
        assertThatThrownBy(() -> codec.encode(new AtomicReference<>(new HashSet<>(Set.of("a", "b")))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered")
                .hasMessageContaining(HashSet.class.getName());

        assertThatThrownBy(() -> codec.encode(new AtomicReference<>(new HashMap<>(Map.of("a", 1)))))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("Unordered")
                .hasMessageContaining(HashMap.class.getName());
    }

    @Test
    void orderedCollectionsNestedInOptionalAreAccepted() {
        // Acceptance is about the deterministic-shape check: an ordered collection inside an Optional must
        // not be rejected. (Jackson serializes Optional as its contained value, so the encoded form is the
        // contained collection's encoding; round-trip equality of the Optional wrapper itself is not asserted.)
        assertThatCode(() -> codec.encode(Optional.of(new LinkedHashSet<>(List.of("a", "b")))))
                .doesNotThrowAnyException();

        Map<String, Integer> orderedMap = new LinkedHashMap<>();
        orderedMap.put("first", 1);
        orderedMap.put("second", 2);
        assertThatCode(() -> codec.encode(Optional.of(orderedMap))).doesNotThrowAnyException();
        assertThatCode(() -> codec.encode(Optional.empty())).doesNotThrowAnyException();
    }

    @Test
    void orderedCollectionsNestedInAtomicReferenceAreAccepted() {
        assertThatCode(() -> codec.encode(new AtomicReference<>(new LinkedHashSet<>(List.of("a", "b")))))
                .doesNotThrowAnyException();
    }

    @Test
    void singleArgumentConstructorKeyRoundTripsUnderJackson3() {
        // Behaviour change: Jackson 2 rejected a key class with only a single-argument constructor and no
        // no-arg constructor / @JsonCreator; Jackson 3 treats such a constructor as an implicit creator, so
        // the key round-trips. Pin the current (Jackson 3) behaviour.
        SingleArgKey key = new SingleArgKey("alpha");
        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isInstanceOf(SingleArgKey.class).isEqualTo(key);
    }

    public static final class SingleArgKey {
        private final String value;

        public SingleArgKey(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof SingleArgKey other && java.util.Objects.equals(value, other.value);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hashCode(value);
        }
    }

    @Test
    void orderedCollectionsKeepTheirRuntimeTypesWhenRoundTripped() {
        List<String> list = List.of("first", "second");
        Object decodedList = codec.decode(codec.encode(list));
        assertThat(decodedList).isInstanceOf(list.getClass()).isEqualTo(list);

        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("first", 1);
        map.put("second", 2);
        Object decodedMap = codec.decode(codec.encode(map));
        assertThat(decodedMap).isInstanceOf(LinkedHashMap.class).isEqualTo(map);
        assertThat(new ArrayList<Object>(((Map<?, ?>) decodedMap).keySet())).containsExactly("first", "second");
    }

    @Test
    void defaultCacheKeysRoundTrip() {
        DefaultCacheKey key = new DefaultCacheKey("my-cache");
        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isInstanceOf(DefaultCacheKey.class).isEqualTo(key);
    }

    @Test
    void recordKeysRoundTrip() {
        PointRecord key = new PointRecord(5, 6);
        Object decoded = codec.decode(codec.encode(key));
        assertThat(decoded).isEqualTo(key);
    }

    public record PointRecord(int x, int y) {
    }

    public record CollectionKey(Set<String> values) {
    }

    // --- failure modes -------------------------------------------------------

    @Test
    void nullKeyIsRejected() {
        assertThatThrownBy(() -> codec.encode(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("null");
    }

    @Test
    void unserializableKeyIsRejectedAtStoreTimeNamingTheClass() {
        UnserializableKey key = new UnserializableKey();
        assertThatThrownBy(() -> codec.encode(key))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining(UnserializableKey.class.getName());
    }

    @Test
    void unserializableCompositeElementIsRejectedNamingTheClass() {
        CompositeCacheKey key = new CompositeCacheKey("ok", new UnserializableKey());
        assertThatThrownBy(() -> codec.encode(key))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining(UnserializableKey.class.getName());
    }

    @Test
    void oversizedKeyIsRejectedWithDescriptiveError() {
        String longKey = "k".repeat(300); // encodes well over 255 base64url characters
        assertThatThrownBy(() -> codec.encode(longKey))
                .isInstanceOf(CacheKeyEncodingException.class)
                .hasMessageContaining("255")
                .hasMessageContaining(String.class.getName());

        // A key that fits must still be accepted (boundary sanity).
        String fittingKey = "k".repeat(100);
        assertThat(codec.encode(fittingKey).length()).isLessThanOrEqualTo(255);
    }

    @Test
    void decodingGarbageFailsCleanly() {
        assertThatThrownBy(() -> codec.decode("!!!not-base64url!!!"))
                .isInstanceOf(CacheKeyEncodingException.class);
    }
}
