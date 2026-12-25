package io.quarkiverse.nats.cache.runtime.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.POJONode;

/**
 * Direct tests of the typed JSON bridge through its public seam: plain-tree operations, typed value/tree conversion,
 * the type allow-list trust boundary, and unchecked translation of Jackson failures.
 */
class TypedJsonTest {

    // In an application the recorder allows the application's packages; here, the fixtures'.
    private final CacheTypeAllowList fixtures = new CacheTypeAllowList(
            Set.of(TypedJsonTest.class.getPackageName()), List.of());
    private final TypedJson typedJson = TypedJson.create(fixtures);

    public static final class Versioned {
        private String name;

        public Versioned() {
        }

        public Versioned(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }
    }

    public static final class Customer {
        private String name;
        private List<Address> addresses;
        private Map<String, Integer> scores;

        public Customer() {
        }

        public Customer(String name, List<Address> addresses, Map<String, Integer> scores) {
            this.name = name;
            this.addresses = addresses;
            this.scores = scores;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(List<Address> addresses) {
            this.addresses = addresses;
        }

        public Map<String, Integer> getScores() {
            return scores;
        }

        public void setScores(Map<String, Integer> scores) {
            this.scores = scores;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Customer)) {
                return false;
            }
            Customer customer = (Customer) o;
            return Objects.equals(name, customer.name)
                    && Objects.equals(addresses, customer.addresses)
                    && Objects.equals(scores, customer.scores);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, addresses, scores);
        }
    }

    public static final class Address {
        private String street;
        private int number;

        public Address() {
        }

        public Address(String street, int number) {
            this.street = street;
            this.number = number;
        }

        public String getStreet() {
            return street;
        }

        public void setStreet(String street) {
            this.street = street;
        }

        public int getNumber() {
            return number;
        }

        public void setNumber(int number) {
            this.number = number;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Address)) {
                return false;
            }
            Address address = (Address) o;
            return number == address.number && Objects.equals(street, address.street);
        }

        @Override
        public int hashCode() {
            return Objects.hash(street, number);
        }
    }

    public record Point(int x, int y) {
    }

    public static final class NestedUntrustedInitializer {
        static {
            System.setProperty("nats-cache.test.nested-untrusted-initialized", "true");
        }

        public NestedUntrustedInitializer() {
        }

        public String getValue() {
            return null;
        }

        public void setValue(String value) {
        }
    }

    public static final class ArrayUntrustedInitializer {
        static {
            System.setProperty("nats-cache.test.array-untrusted-initialized", "true");
        }

        public ArrayUntrustedInitializer() {
        }

        public String getValue() {
            return null;
        }

        public void setValue(String value) {
        }
    }

    /** Serialization fails deterministically because its property getter throws. */
    public static final class Unserializable {
        public String getBoom() {
            throw new IllegalStateException("boom");
        }
    }

    private static byte[] utf8(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    // --- plain-tree operations -------------------------------------------------

    @Test
    void plainTreesParseSerializeAndCreateNodes() {
        byte[] json = utf8("{\"name\":\"n\",\"values\":[1,true,\"x\"]}");
        JsonNode parsed = typedJson.readTree(json);
        assertThat(parsed.path("name").asText()).isEqualTo("n");
        assertThat(parsed.path("values")).hasSize(3);

        assertThat(typedJson.readTree(typedJson.writeTree(parsed))).isEqualTo(parsed);

        ObjectNode created = typedJson.createObjectNode();
        created.put("k", "v");
        created.putArray("a").add(1);
        assertThat(typedJson.writeTree(created)).isEqualTo(utf8("{\"k\":\"v\",\"a\":[1]}"));
    }

    @Test
    void typedBytesRoundTripAndPreserveBigDecimalScale() {
        BigDecimal value = new BigDecimal("1.50");
        byte[] bytes = typedJson.valueToBytes(value);
        Object decoded = typedJson.valueFromBytes(bytes);
        assertThat(decoded).isInstanceOf(BigDecimal.class).isEqualTo(value);
        assertThat(((BigDecimal) decoded).scale()).isEqualTo(2);

        Customer customer = new Customer("Ada", List.of(new Address("Main", 1)), Map.of("tier", 3));
        assertThat(typedJson.valueFromBytes(typedJson.valueToBytes(customer))).isEqualTo(customer);
        assertThat(typedJson.valueFromBytes(typedJson.valueToBytes(null))).isNull();
    }

    @Test
    void typePropertyIsTheStoredTypeMarker() {
        assertThat(typedJson.typeProperty()).isEqualTo("@class");
        JsonNode tree = typedJson.valueToTree(new Versioned("n"));
        assertThat(tree.path(typedJson.typeProperty()).asText()).isEqualTo(Versioned.class.getName());
    }

    // --- typed conversions -----------------------------------------------------

    @Test
    void scalarsRoundTripWithTheirRuntimeTypes() {
        for (Object value : List.of("text", 42, 42L, 1.5d, true, new BigDecimal("12.34"))) {
            Object decoded = typedJson.treeToValue(typedJson.valueToTree(value));
            assertThat(decoded).isEqualTo(value).isInstanceOf(value.getClass());
        }
    }

    @Test
    void finalPojosRoundTripWithExactRuntimeClassAndNestedValues() {
        Customer customer = new Customer("Ada", List.of(new Address("Main", 1)),
                Map.of("tier", 3));
        Object decoded = typedJson.treeToValue(typedJson.valueToTree(customer));
        assertThat(decoded).isInstanceOf(Customer.class).isEqualTo(customer);
    }

    @Test
    void recordsRoundTrip() {
        Point point = new Point(3, 4);
        Object decoded = typedJson.treeToValue(typedJson.valueToTree(point));
        assertThat(decoded).isInstanceOf(Point.class).isEqualTo(point);
    }

    @Test
    void mutableAndImmutableCollectionsAndMapsRoundTrip() {
        List<String> mutableList = new ArrayList<>(List.of("a", "b"));
        List<String> immutableList = List.of("a", "b");
        Set<String> mutableSet = new HashSet<>(List.of("x", "y"));
        Set<String> immutableSet = Set.of("x", "y");
        Map<String, Integer> mutableMap = new LinkedHashMap<>();
        mutableMap.put("n", 1);
        mutableMap.put("m", 2);
        Map<String, Integer> immutableMap = Map.of("n", 1, "s", 2);

        for (Object value : List.of(mutableList, immutableList, mutableSet, immutableSet,
                mutableMap, immutableMap)) {
            Object decoded = typedJson.treeToValue(typedJson.valueToTree(value));
            assertThat(decoded).isEqualTo(value);
            assertThat(decoded.getClass()).isEqualTo(value.getClass());
        }

        List<?> decodedList = (List<?>) typedJson.treeToValue(typedJson.valueToTree(immutableList));
        assertThatThrownBy(() -> ((List<Object>) decodedList).add("c"))
                .isInstanceOf(UnsupportedOperationException.class);
        Map<?, ?> decodedMap = (Map<?, ?>) typedJson.treeToValue(typedJson.valueToTree(immutableMap));
        assertThatThrownBy(() -> ((Map<Object, Object>) decodedMap).put("extra", 3))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void nestedCollectionsAndMapsKeepElementTypes() {
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("points", List.of(new Point(1, 2), new Point(3, 4)));
        nested.put("addresses", new ArrayList<>(List.of(new Address("Main", 1))));
        nested.put("byName", new HashMap<>(Map.of("ada", new Customer("Ada", List.of(), Map.of()))));

        Object decoded = typedJson.treeToValue(typedJson.valueToTree(nested));
        assertThat(decoded).isEqualTo(nested);
        List<?> points = (List<?>) ((Map<?, ?>) decoded).get("points");
        assertThat(points.get(0)).isInstanceOf(Point.class);
    }

    @Test
    void arraysKeepTheirComponentType() {
        Customer[] customers = { new Customer("Ada", List.of(new Address("Main", 1)), Map.of()) };
        Object decoded = typedJson.treeToValue(typedJson.valueToTree(customers));
        assertThat(decoded).isInstanceOf(Customer[].class);
        assertThat((Object[]) decoded).containsExactly(customers);
    }

    @Test
    void javaTimeTypesRoundTrip() {
        for (Object value : List.of(
                LocalDate.of(2024, 5, 17),
                LocalDateTime.of(2024, 5, 17, 10, 15, 30),
                Instant.parse("2024-05-17T10:15:30Z"),
                Duration.ofMinutes(90))) {
            Object decoded = typedJson.treeToValue(typedJson.valueToTree(value));
            assertThat(decoded).isEqualTo(value).isInstanceOf(value.getClass());
        }
    }

    @Test
    void nullRoundTripsAsANullTreeAndNullValue() {
        JsonNode tree = typedJson.valueToTree(null);
        assertThat(tree).isNotNull();
        assertThat(tree.isNull()).isTrue();
        assertThat(typedJson.treeToValue(tree)).isNull();
    }

    // --- type allow-list trust boundary ---------------------------------------

    @Test
    void foreignClassesAreRefused() {
        JsonNode tree = typedJson.readTree(utf8("{\"@class\":\"com.example.Gadget\",\"x\":1}"));
        assertThatThrownBy(() -> typedJson.treeToValue(tree))
                .isInstanceOf(TypedJsonException.class);
    }

    @Test
    void jdkSubPackagesAreRefused() {
        JsonNode tree = typedJson.readTree(utf8("{\"@class\":\"java.util.logging.FileHandler\"}"));
        assertThatThrownBy(() -> typedJson.treeToValue(tree))
                .isInstanceOf(TypedJsonException.class);
    }

    @Test
    void deniedArrayElementTypesAreRefused() {
        JsonNode tree = typedJson.readTree(utf8("[\"[Lcom.example.Gadget;\",[]]"));
        assertThatThrownBy(() -> typedJson.treeToValue(tree))
                .isInstanceOf(TypedJsonException.class)
                .hasMessageContaining("denied");
    }

    @Test
    void nestedUntrustedTypeMetadataIsRejectedBeforeClassInitialization() {
        String className = NestedUntrustedInitializer.class.getName();
        TypedJson jdkOnly = TypedJson.create(new CacheTypeAllowList(Set.of(), List.of()));
        String planted = "[\"java.util.ArrayList\",[{\"@class\":\"" + className
                + "\",\"value\":\"planted\"}]]";
        System.clearProperty("nats-cache.test.nested-untrusted-initialized");

        assertThatThrownBy(() -> jdkOnly.valueFromBytes(utf8(planted)))
                .isInstanceOf(TypedJsonException.class)
                .hasMessageContaining("denied");
        assertThat(System.getProperty("nats-cache.test.nested-untrusted-initialized")).isNull();
    }

    @Test
    void untrustedArrayTypeMetadataIsRejectedBeforeClassInitialization() {
        String className = ArrayUntrustedInitializer.class.getName();
        TypedJson jdkOnly = TypedJson.create(new CacheTypeAllowList(Set.of(), List.of()));
        String planted = "[\"[L" + className + ";\",[{\"value\":\"planted\"}]]";
        System.clearProperty("nats-cache.test.array-untrusted-initialized");

        assertThatThrownBy(() -> jdkOnly.valueFromBytes(utf8(planted)))
                .isInstanceOf(TypedJsonException.class)
                .hasMessageContaining("denied");
        assertThat(System.getProperty("nats-cache.test.array-untrusted-initialized")).isNull();
    }

    @Test
    void arrayTypeNameIsDeniedBeforeJacksonResolvesTheClass() {
        TypedJson jdkOnly = TypedJson.create(new CacheTypeAllowList(Set.of(), List.of()));
        byte[] planted = utf8("[\"[Lcom.example.NotPresentGadget;\",[]]");

        assertThatThrownBy(() -> jdkOnly.valueFromBytes(planted))
                .isInstanceOf(TypedJsonException.class)
                .hasMessageContaining("denied");
    }

    @Test
    void unknownPropertiesAreIgnored() {
        String json = "{\"@class\":\"" + Versioned.class.getName()
                + "\",\"name\":\"n\",\"removedField\":42}";
        Object decoded = typedJson.treeToValue(typedJson.readTree(utf8(json)));
        assertThat(decoded).isInstanceOf(Versioned.class);
        assertThat(((Versioned) decoded).getName()).isEqualTo("n");
    }

    @Test
    void allowListsAreIsolatedPerTypedJsonInstance() {
        TypedJson jdkOnly = TypedJson.create(new CacheTypeAllowList(Set.of(), List.of()));
        JsonNode tree = typedJson.valueToTree(new Versioned("n"));

        assertThat(typedJson.treeToValue(tree)).isInstanceOf(Versioned.class);
        assertThatThrownBy(() -> jdkOnly.treeToValue(tree))
                .isInstanceOf(TypedJsonException.class);
        // Building the narrower bridge did not narrow the wider one.
        assertThat(typedJson.treeToValue(tree)).isInstanceOf(Versioned.class);
    }

    // --- failure translation ---------------------------------------------------

    @Test
    void malformedJsonFailsAsTypedJsonException() {
        assertThatThrownBy(() -> typedJson.readTree(utf8("{not json")))
                .isInstanceOf(TypedJsonException.class)
                .hasCauseInstanceOf(Exception.class);
        assertThatThrownBy(() -> typedJson.readTree(new byte[] { 1, 2, 3 }))
                .isInstanceOf(TypedJsonException.class);
    }

    @Test
    void failedTypedConversionFailsAsTypedJsonException() {
        assertThatThrownBy(() -> typedJson.treeToValue(typedJson.createObjectNode()))
                .isInstanceOf(TypedJsonException.class);
        String json = "{\"@class\":\"" + Customer.class.getName() + "\",\"addresses\":42}";
        assertThatThrownBy(() -> typedJson.treeToValue(typedJson.readTree(utf8(json))))
                .isInstanceOf(TypedJsonException.class);
    }

    @Test
    void treeConversionsDoNotDoubleWrapTypedJsonExceptions() {
        // valueToTree / treeToValue delegate to valueToBytes / valueFromBytes, which already translate
        // failures into TypedJsonException; the outer method must preserve that exception rather than
        // wrapping it in a second TypedJsonException.
        assertThatThrownBy(() -> typedJson.valueToTree(new Unserializable()))
                .isInstanceOf(TypedJsonException.class)
                .satisfies(e -> assertThat(e.getCause()).isNotInstanceOf(TypedJsonException.class));

        JsonNode foreign = typedJson.readTree(utf8("{\"@class\":\"com.example.Gadget\",\"x\":1}"));
        assertThatThrownBy(() -> typedJson.treeToValue(foreign))
                .isInstanceOf(TypedJsonException.class)
                .satisfies(e -> assertThat(e.getCause()).isNotInstanceOf(TypedJsonException.class));
    }

    @Test
    void serializationAndTreeFailuresFailAsTypedJsonException() {
        Unserializable unserializable = new Unserializable();

        assertThatThrownBy(() -> typedJson.valueToBytes(unserializable))
                .isInstanceOf(TypedJsonException.class)
                .hasCauseInstanceOf(Exception.class);
        assertThatThrownBy(() -> typedJson.valueFromBytes(utf8("{not json")))
                .isInstanceOf(TypedJsonException.class)
                .hasCauseInstanceOf(Exception.class);
        assertThatThrownBy(() -> typedJson.valueToTree(unserializable))
                .isInstanceOf(TypedJsonException.class)
                .hasCauseInstanceOf(Exception.class);

        ObjectNode withUnserializable = typedJson.createObjectNode();
        withUnserializable.set("bad", new POJONode(unserializable));
        assertThatThrownBy(() -> typedJson.writeTree(withUnserializable))
                .isInstanceOf(TypedJsonException.class)
                .hasCauseInstanceOf(Exception.class);
    }
}
