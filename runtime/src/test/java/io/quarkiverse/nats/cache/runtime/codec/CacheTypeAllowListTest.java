package io.quarkiverse.nats.cache.runtime.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

class CacheTypeAllowListTest {

    private final CacheTypeAllowList allowList = new CacheTypeAllowList(
            Set.of(CacheTypeAllowListTest.class.getPackageName()), List.of("org.example.allowed."));
    private final TypedJson typedJson = TypedJson.create(allowList);
    private final KeyCodec keyCodec = new KeyCodec(typedJson);
    private final ValueCodec valueCodec = new ValueCodec(typedJson);

    public static final class Versioned {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }
    }

    public static final class NestedUntrustedInitializer {
        static {
            System.setProperty("nats-cache.test.value-codec-untrusted-initialized", "true");
        }

        public NestedUntrustedInitializer() {
        }

        public String getValue() {
            return null;
        }

        public void setValue(String value) {
        }
    }

    private static byte[] envelope(String data) {
        return ("{\"data\":" + data + "}").getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void storedValueNamingAForeignClassIsRefused() {
        // A planted payload must not get Jackson to instantiate an arbitrary class from the classpath.
        assertThatThrownBy(() -> valueCodec.decode(envelope("{\"@class\":\"com.example.Gadget\",\"x\":1}")))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("denied");
    }

    @Test
    void nestedPlantedTypeIsRejectedBeforeInitializationThroughValueCodec() {
        String className = NestedUntrustedInitializer.class.getName();
        CacheTypeAllowList jdkOnly = new CacheTypeAllowList(Set.of(), List.of());
        ValueCodec codec = new ValueCodec(TypedJson.create(jdkOnly));
        String nested = "[\"java.util.ArrayList\",[{\"@class\":\"" + className
                + "\",\"value\":\"planted\"}]]";
        System.clearProperty("nats-cache.test.value-codec-untrusted-initialized");

        assertThatThrownBy(() -> codec.decode(envelope(nested)))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("denied");
        assertThat(System.getProperty("nats-cache.test.value-codec-untrusted-initialized")).isNull();
    }

    @Test
    void jdkSubPackagesAreNotAllowedByTheirParent() {
        assertThatThrownBy(() -> valueCodec.decode(envelope("{\"@class\":\"java.util.logging.FileHandler\"}")))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("denied");
    }

    @Test
    void storedKeyNamingAForeignClassIsRefused() {
        String encoded = java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString("{\"@class\":\"com.example.Gadget\"}".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> keyCodec.decode(encoded)).isInstanceOf(CacheKeyEncodingException.class);
    }

    @Test
    void foreignClassInsideAnArrayIsRefused() {
        assertThatThrownBy(() -> valueCodec.decode(envelope("[\"[Lcom.example.Gadget;\",[]]")))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("denied");
    }

    @Test
    void decisionsFollowPackagesNotPrefixesOfNames() {
        assertThat(allowList.isAllowed("java.lang.String")).isTrue();
        assertThat(allowList.isAllowed("[Ljava.lang.String;")).isTrue();
        assertThat(allowList.isAllowed("[[Lorg.example.allowed.Model;")).isTrue();
        assertThat(allowList.isAllowed("[I")).isTrue();
        assertThat(allowList.isAllowed("[Lcom.example.Gadget;")).isFalse();
        assertThat(allowList.isAllowed("[Lorg.example.allowed.Model")).isFalse();
        assertThat(allowList.isAllowed("java.util.ImmutableCollections$ListN")).isTrue();
        assertThat(allowList.isAllowed("java.time.Instant")).isTrue();
        assertThat(allowList.isAllowed("java.util.concurrent.ConcurrentHashMap")).isFalse();
        assertThat(allowList.isAllowed("javax.naming.InitialContext")).isFalse();
        assertThat(allowList.isAllowed("org.example.allowed.Model")).isTrue();
        assertThat(allowList.isAllowed("org.example.allowed.sub.Model")).isTrue();
        assertThat(allowList.isAllowed("org.example.allowedtoo.Model")).isFalse();
    }

    @Test
    void entriesWrittenByAnOlderClassVersionStillDecode() {
        // A field removed from a cached class must not make every old entry undecodable after a deploy.
        String data = "{\"@class\":\"" + Versioned.class.getName() + "\",\"name\":\"n\",\"removedField\":42}";
        Object decoded = valueCodec.decode(envelope(data));
        assertThat(decoded).isInstanceOf(Versioned.class);
        assertThat(((Versioned) decoded).getName()).isEqualTo("n");
    }

    @Test
    void differentlyConfiguredCodecsDoNotShareState() {
        // Two applications in one JVM (test suites, dev-mode restarts) must not widen each other's trust boundary.
        CacheTypeAllowList fixtures = new CacheTypeAllowList(Set.of(CacheTypeAllowListTest.class.getPackageName()),
                List.of());
        CacheTypeAllowList jdkOnly = new CacheTypeAllowList(Set.of(), List.of());
        TypedJson wideBridge = TypedJson.create(fixtures);
        TypedJson narrowBridge = TypedJson.create(jdkOnly);
        byte[] payload = new ValueCodec(wideBridge).encode(new Versioned());

        assertThat(new ValueCodec(wideBridge).decode(payload)).isInstanceOf(Versioned.class);
        assertThatThrownBy(() -> new ValueCodec(narrowBridge).decode(payload))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("denied");
        // ...and the other way round: building the narrower codec did not narrow the wider one.
        assertThat(new ValueCodec(wideBridge).decode(payload)).isInstanceOf(Versioned.class);

        assertThat(fixtures.isAllowed(Versioned.class.getName())).isTrue();
        assertThat(jdkOnly.isAllowed(Versioned.class.getName())).isFalse();
        assertThat(allowList.isAllowed("org.example.allowed.Model")).isTrue();
        assertThat(fixtures.isAllowed("org.example.allowed.Model")).isFalse();
    }

    @Test
    void keyCodecsWithDifferentAllowListsDoNotShareTheirValidationMemo() {
        KeyCodec wide = new KeyCodec(TypedJson.create(new CacheTypeAllowList(
                Set.of(CacheTypeAllowListTest.class.getPackageName()), List.of())));
        KeyCodec narrow = new KeyCodec(TypedJson.create(new CacheTypeAllowList(Set.of(), List.of())));
        Versioned key = new Versioned();
        key.setName("k");

        assertThat(wide.encode(key)).isNotEmpty();
        // The wide codec having validated the class must not let the narrow one accept it.
        assertThatThrownBy(() -> narrow.encode(key)).isInstanceOf(CacheKeyEncodingException.class);
    }
}
