package io.quarkiverse.nats.cache.runtime.codec;

import java.util.Objects;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * The Jackson-backed {@link TypedJson} implementation.
 *
 * <p>
 * Two mappers are kept deliberately separate because of a Jackson constraint: with default typing
 * ({@code EVERYTHING}, property-based via {@code @class}) enabled, tree operations such as {@code readTree} /
 * {@code valueToTree} fail — they deserialize into {@code JsonNode}, which Jackson then tries to resolve
 * as a typed subtype and rejects. Therefore:
 * <ul>
 * <li>the typed mapper embeds type info (class ids, property-based) so that
 * {@code readValue(json, Object.class)} reconstructs the exact runtime class despite generic erasure of
 * {@code Uni<V>}. It is used only for serializing/deserializing whole objects via
 * {@code writeValueAsBytes} / {@code readValue(..., Object.class)} — never for tree operations;</li>
 * <li>the plain mapper performs all structural work (envelope, composite-key trees, and tree operations)
 * without any typing.</li>
 * </ul>
 *
 * <p>
 * Typing behavior (verified empirically on Jackson 2.17 through 2.22): natural types (String, Integer,
 * Double, Boolean) serialize without a marker and decode back to their natural Java types; {@code Long} is
 * wrapped as {@code ["java.lang.Long",42]} so it stays distinct from {@code Integer}; POJOs get an
 * {@code @class} property carrying the exact runtime class name.
 *
 * <p>
 * <b>Typing mode:</b> {@link ObjectMapper.DefaultTyping#EVERYTHING} is deprecated since Jackson 2.17
 * (removed in Jackson 3.0) and the documented alternative {@code NON_FINAL_AND_ENUMS} was rejected after
 * empirical verification on Jackson 2.21.x: it does not type <em>final</em> classes, so final POJOs and
 * immutable collections ({@code List.of}, {@code Map.of}) serialize without a type id and fail to decode
 * back into their original shape. {@code EVERYTHING} is the only mode in which all of those round-trip
 * (verified: scalars, enums, final POJOs, mutable and immutable collections). Quarkus 3.x pins Jackson 2.x,
 * where this setting remains fully functional; if a future Quarkus ships Jackson 3, this implementation
 * must be revisited as part of that major migration.
 *
 * <p>
 * <b>Type safety:</b> stored type ids are untrusted input, so the typed mapper only resolves classes
 * accepted by the application's {@link CacheTypeAllowList}. Unknown properties are ignored so that entries
 * written before a field was removed from a cached class still decode after a rolling deploy.
 */
@SuppressWarnings("deprecation") // DefaultTyping.EVERYTHING: see class javadoc for the verified rationale
final class JacksonTypedJson implements TypedJson {

    /** The property name used for stored type markers with property-based default typing. */
    private static final String TYPE_PROPERTY = "@class";

    /** Plain mapper: structural JSON without default typing; never reconfigured. */
    private final ObjectMapper plain = new ObjectMapper();

    /** Typed mapper: whole-object (de)serialization only — never used for tree operations. */
    private final ObjectMapper typed;

    JacksonTypedJson(CacheTypeAllowList allowList) {
        Objects.requireNonNull(allowList, "allowList must not be null");
        this.typed = typedMapper(allowList);
    }

    @Override
    public JsonNode readTree(byte[] json) {
        try {
            return plain.readTree(json);
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public byte[] writeTree(JsonNode tree) {
        try {
            return plain.writeValueAsBytes(tree);
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public ObjectNode createObjectNode() {
        return plain.createObjectNode();
    }

    @Override
    public String typeProperty() {
        return TYPE_PROPERTY;
    }

    @Override
    public byte[] valueToBytes(Object value) {
        try {
            return typed.writeValueAsBytes(value);
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public Object valueFromBytes(byte[] json) {
        try {
            return typed.readValue(json, Object.class);
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public JsonNode valueToTree(Object value) {
        try {
            return plain.readTree(typed.writeValueAsBytes(value));
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public Object treeToValue(JsonNode tree) {
        try {
            return typed.readValue(plain.writeValueAsBytes(tree), Object.class);
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    private static ObjectMapper typedMapper(CacheTypeAllowList allowList) {
        ObjectMapper mapper = JsonMapper.builder()
                .activateDefaultTypingAsProperty(
                        allowList.validator(),
                        ObjectMapper.DefaultTyping.EVERYTHING,
                        TYPE_PROPERTY)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
        // jackson-datatype-jsr310 is provided by quarkus-jackson; register it so JSR-310 date/time
        // types round-trip instead of failing with "Java 8 date/time type not supported by default".
        mapper.registerModule(new JavaTimeModule());
        return mapper;
    }
}
