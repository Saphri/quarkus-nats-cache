package io.quarkiverse.nats.cache.runtime.codec;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

import com.fasterxml.jackson.annotation.JsonTypeInfo;

import tools.jackson.databind.DefaultTyping;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.jsontype.impl.DefaultTypeResolverBuilder;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The Jackson-backed {@link TypedJson} implementation.
 *
 * <p>
 * The plain and typed mappers are deliberately separate: typed JSON carries polymorphic metadata and is used
 * only for whole values, while plain JSON handles envelope and composite-key trees. Keeping those paths apart
 * prevents metadata from being interpreted as a type id while parsing structural nodes.
 *
 * <p>
 * Jackson 3 removed the {@code EVERYTHING} default-typing mode. {@link AllTypesResolverBuilder} restores the
 * required all-types behavior by extending {@code tools.jackson.databind.jsontype.impl.DefaultTypeResolverBuilder}
 * (an implementation package, not a public type-resolver API) and overriding {@code useForType} to return
 * {@code true} for every type. This is necessary because cache values have no declared Java return type at read
 * time: final POJOs, records, scalars, and immutable collection implementations all need their runtime type
 * retained. Stored type names are resolved only through the application's {@link CacheTypeAllowList}.
 */
final class JacksonTypedJson implements TypedJson {

    /** The property name used for stored type markers. */
    private static final String TYPE_PROPERTY = "@class";

    /** Plain mapper: structural JSON without polymorphic typing. */
    private final ObjectMapper plain = JsonMapper.builder().build();

    /** Typed mapper: whole-value serialization only; tree operations use {@link #plain}. */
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
            byte[] json = typed.writerFor(Object.class).writeValueAsBytes(value);
            if (value == null) {
                return json;
            }
            JsonNode tree = plain.readTree(json);
            if (typeName(tree) == null) {
                // Jackson leaves natural scalar values untyped even when a resolver is configured. Add the
                // standard wrapper-array type id so the bridge preserves their exact runtime classes too.
                ArrayNode typedScalar = plain.createArrayNode();
                typedScalar.add(value.getClass().getName());
                typedScalar.add(tree);
                return plain.writeValueAsBytes(typedScalar);
            }
            return json;
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public Object valueFromBytes(byte[] json) {
        try {
            JsonNode tree = plain.readTree(json);
            if (tree.isNull()) {
                return null;
            }
            String typeName = typeName(tree);
            if (typeName == null) {
                if (tree.isValueNode()) {
                    // Primitive JSON values have an unambiguous, safe natural Java representation. Retaining
                    // this path also keeps plain scalar entries in pre-existing buckets readable.
                    return typed.readValue(json, Object.class);
                }
                throw new TypedJsonException("Stored value has no runtime type marker", null);
            }
            return restoreCollectionRuntimeType(typeName, typed.readValue(json, Object.class));
        } catch (TypedJsonException e) {
            throw e;
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public JsonNode valueToTree(Object value) {
        try {
            return plain.readTree(valueToBytes(value));
        } catch (TypedJsonException e) {
            throw e;
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    @Override
    public Object treeToValue(JsonNode tree) {
        try {
            return valueFromBytes(plain.writeValueAsBytes(tree));
        } catch (TypedJsonException e) {
            throw e;
        } catch (Exception e) {
            throw new TypedJsonException(e.getMessage(), e);
        }
    }

    private static String typeName(JsonNode tree) {
        if (tree.isArray() && tree.size() == 2 && tree.get(0).isString()) {
            return tree.get(0).asText();
        }
        if (tree.isObject() && tree.has(TYPE_PROPERTY)) {
            return tree.path(TYPE_PROPERTY).asText(null);
        }
        return null;
    }

    /** Jackson 3 decodes JDK immutable collection implementations through mutable collection deserializers. */
    private static Object restoreCollectionRuntimeType(String typeName, Object value) {
        if (typeName.startsWith("java.util.ImmutableCollections$List") && value instanceof List<?> list) {
            return copyOrUnmodifiable(() -> List.copyOf(list),
                    () -> Collections.unmodifiableList(new ArrayList<>(list)));
        }
        if (typeName.startsWith("java.util.ImmutableCollections$Set") && value instanceof Set<?> set) {
            return copyOrUnmodifiable(() -> Set.copyOf(set),
                    () -> Collections.unmodifiableSet(new LinkedHashSet<>(set)));
        }
        if (typeName.startsWith("java.util.ImmutableCollections$Map") && value instanceof Map<?, ?> map) {
            return copyOrUnmodifiable(() -> Map.copyOf(map),
                    () -> Collections.unmodifiableMap(new LinkedHashMap<>(map)));
        }
        return value;
    }

    /**
     * Returns {@code copy}'s result, falling back to {@code unmodifiable} when the immutable copy rejects a
     * {@code null} element or entry (the {@code copyOf} factories do; the unmodifiable wrappers do not).
     */
    private static <T> T copyOrUnmodifiable(Supplier<T> copy, Supplier<T> unmodifiable) {
        try {
            return copy.get();
        } catch (NullPointerException e) {
            return unmodifiable.get();
        }
    }

    private static ObjectMapper typedMapper(CacheTypeAllowList allowList) {
        return JsonMapper.builder()
                .setDefaultTyping(new AllTypesResolverBuilder(allowList))
                .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
    }

    /** Applies class-name type ids to every value while delegating type resolution to the allow-list. */
    private static final class AllTypesResolverBuilder extends DefaultTypeResolverBuilder {

        private static final long serialVersionUID = 1L;

        private AllTypesResolverBuilder(CacheTypeAllowList allowList) {
            super(allowList.validator(), DefaultTyping.NON_FINAL_AND_RECORDS,
                    JsonTypeInfo.As.PROPERTY, JsonTypeInfo.Id.CLASS, TYPE_PROPERTY);
        }

        @Override
        public boolean useForType(tools.jackson.databind.JavaType type) {
            return true;
        }
    }
}
