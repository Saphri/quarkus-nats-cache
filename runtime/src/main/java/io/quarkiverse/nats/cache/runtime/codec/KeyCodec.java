package io.quarkiverse.nats.cache.runtime.codec;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Base64;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicMarkableReference;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.AtomicStampedReference;

import io.quarkus.cache.CompositeCacheKey;
import io.quarkus.cache.DefaultCacheKey;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Uniform codec between arbitrary Java cache keys and NATS KV subject-safe strings (design D4).
 *
 * <p>
 * Every key — plain values, POJOs, {@link CompositeCacheKey}, {@link DefaultCacheKey} — is serialized
 * with Jackson (embedded type info) and base64url-encoded (no padding), producing an opaque but fully
 * reversible subject token. Decoding is the exact inverse, so stored keys always round-trip back to the
 * original object; this is what makes {@code invalidateIf(predicate)} work uniformly: every stored key can
 * be decoded back into a Java object for predicate evaluation.
 *
 * <p>
 * Constraints enforced here (spec: *Key type support and clear failure*, *Key length and determinism*):
 * <ul>
 * <li>keys whose class is not reconstructable by Jackson are rejected at store time with an error naming
 * the offending class (validated once per class, then memoized);</li>
 * <li>encoded keys longer than {@link #MAX_ENCODED_KEY_LENGTH} characters are rejected at store time;</li>
 * <li>unordered sets and maps are rejected, including when nested in composite keys or key objects.</li>
 * </ul>
 */
public final class KeyCodec {

    /** NATS subject tokens are limited to 255 characters; KV keys must fit in one token. */
    public static final int MAX_ENCODED_KEY_LENGTH = 255;

    private final TypedJson typedJson;

    /** Key classes already proven reconstructable; per instance, since the answer depends on the allow-list. */
    private final Map<Class<?>, Boolean> roundTripValidated = new ConcurrentHashMap<>();

    /**
     * @param typedJson the application's typed JSON bridge, carrying its type allow-list
     */
    public KeyCodec(TypedJson typedJson) {
        this.typedJson = typedJson;
    }

    /**
     * Encodes a cache key into its subject-safe base64url form.
     *
     * @param key the cache key; must not be null and must be of a Jackson-reconstructable class
     * @return the encoded key, at most {@link #MAX_ENCODED_KEY_LENGTH} characters long
     * @throws CacheKeyEncodingException if the key is null, not serializable/reconstructable, or too long
     */
    public String encode(Object key) {
        Objects.requireNonNull(key, "cache keys must not be null");
        validateDeterministicShape(key, new IdentityHashMap<>());
        byte[] json = toJson(key);
        String encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(json);
        if (encoded.length() > MAX_ENCODED_KEY_LENGTH) {
            throw new CacheKeyEncodingException(String.format(
                    "Encoded cache key of class '%s' is %d characters long, exceeding the NATS KV limit of %d characters. Use a shorter key.",
                    key.getClass().getName(), encoded.length(), MAX_ENCODED_KEY_LENGTH));
        }
        validateRoundTrip(key, json);
        return encoded;
    }

    /**
     * Decodes a stored (subject-safe) cache key back into its original Java object.
     *
     * @param encoded the encoded key as stored in the bucket
     * @return the reconstructed key object
     * @throws CacheKeyEncodingException if the token is not valid base64url or the payload is not decodable
     */
    public Object decode(String encoded) {
        Objects.requireNonNull(encoded, "encoded cache key must not be null");
        byte[] json;
        try {
            json = Base64.getUrlDecoder().decode(encoded);
        } catch (IllegalArgumentException e) {
            throw new CacheKeyEncodingException("Stored cache key is not valid base64url: " + encoded, e);
        }
        return fromJson(json);
    }

    private byte[] toJson(Object key) {
        try {
            if (key instanceof CompositeCacheKey composite) {
                // CompositeCacheKey has no no-arg constructor and its elements are heterogeneous, so it is
                // encoded explicitly as a typed object whose "keyElements" array carries per-element type info.
                ObjectNode root = typedJson.createObjectNode();
                root.put(typedJson.typeProperty(), CompositeCacheKey.class.getName());
                ArrayNode elements = root.putArray("keyElements");
                for (Object element : composite.getKeyElements()) {
                    elements.add(typedJson.valueToTree(element));
                }
                return typedJson.writeTree(root);
            }
            if (key instanceof DefaultCacheKey defaultKey) {
                // DefaultCacheKey exposes no getter and has no no-arg constructor; encode it explicitly.
                ObjectNode root = typedJson.createObjectNode();
                root.put(typedJson.typeProperty(), DefaultCacheKey.class.getName());
                root.put("cacheName", cacheNameOf(defaultKey));
                return typedJson.writeTree(root);
            }
            // Everything else: the typed bridge embeds the type marker for POJOs and wraps Long values.
            return typedJson.valueToBytes(key);
        } catch (CacheKeyEncodingException e) {
            throw e;
        } catch (TypedJsonException e) {
            throw new CacheKeyEncodingException(
                    "Cannot serialize cache key of class '" + key.getClass().getName() + "': " + e.getMessage(), e);
        }
    }

    private Object fromJson(byte[] json) {
        try {
            JsonNode root = typedJson.readTree(json);
            if (root.isObject()) {
                String type = root.path(typedJson.typeProperty()).asText(null);
                if (CompositeCacheKey.class.getName().equals(type)) {
                    JsonNode elements = root.path("keyElements");
                    Object[] array = new Object[elements.size()];
                    int i = 0;
                    for (JsonNode element : elements) {
                        array[i++] = typedJson.treeToValue(element);
                    }
                    return new CompositeCacheKey(array);
                }
                if (DefaultCacheKey.class.getName().equals(type)) {
                    return new DefaultCacheKey(root.path("cacheName").asText());
                }
            }
            // Plain values and typed POJOs: direct typed bytes preserve the exact stored format and runtime class.
            return typedJson.valueFromBytes(json);
        } catch (TypedJsonException e) {
            throw new CacheKeyEncodingException("Cannot decode stored cache key: " + e.getMessage(), e);
        }
    }

    /**
     * Fail-fast validation (design D4): on first use of a key class, attempt a trial reconstruction and
     * reject classes Jackson cannot build back, naming the offending class. Results are memoized per class.
     */
    private void validateRoundTrip(Object key, byte[] json) {
        Class<?> keyClass = key.getClass();
        if (key instanceof CompositeCacheKey composite) {
            // A previously validated composite says nothing about the elements of a new one, so element
            // validation must not be skipped by the memo check. Each element class carries its own memo
            // entry, so repeat keys stay cheap.
            for (Object element : composite.getKeyElements()) {
                validateElement(element);
            }
            return;
        }
        if (roundTripValidated.containsKey(keyClass)) {
            return;
        }
        try {
            fromJson(json); // trial reconstruction; throws CacheKeyEncodingException if not reconstructable
        } catch (CacheKeyEncodingException e) {
            throw new CacheKeyEncodingException(
                    "Cache key class '" + keyClass.getName() + "' is not supported by the NATS KV cache codec: "
                            + e.getMessage(),
                    e);
        }
        roundTripValidated.put(keyClass, Boolean.TRUE);
    }

    private void validateElement(Object element) {
        if (element == null) {
            return; // null elements are representable (NullNode) and decode back to null
        }
        Class<?> elementClass = element.getClass();
        if (roundTripValidated.containsKey(elementClass)) {
            return;
        }
        try {
            fromJson(toJson(element)); // trial round-trip of the element alone
        } catch (CacheKeyEncodingException e) {
            throw new CacheKeyEncodingException(
                    "Composite cache key element class '" + elementClass.getName()
                            + "' is not supported by the NATS KV cache codec: "
                            + e.getMessage(),
                    e);
        }
        roundTripValidated.put(elementClass, Boolean.TRUE);
    }

    /**
     * Deliberately not memoized, unlike {@link #validateRoundTrip(Object, byte[])}: round-trip
     * reconstructability is a property of the key's class, so it can be cached per class, but deterministic
     * shape depends on the runtime contents of this particular instance. A field declared as {@code Set} or
     * {@code Map} (or wrapped in an {@code Optional} / {@code AtomicReference}) may hold a {@code LinkedHashSet}
     * in one instance and a {@code HashSet} in another, so every encode must walk the instance graph.
     */
    private void validateDeterministicShape(Object value, IdentityHashMap<Object, Boolean> visited) {
        if (value == null || isScalar(value.getClass()) || visited.put(value, Boolean.TRUE) != null) {
            return;
        }

        if (value instanceof CompositeCacheKey composite) {
            for (Object element : composite.getKeyElements()) {
                validateDeterministicShape(element, visited);
            }
            return;
        }
        if (value instanceof Map<?, ?> map) {
            if (!(map instanceof LinkedHashMap<?, ?>) && !(map instanceof SortedMap<?, ?>)) {
                throw unorderedCollection(value, "Map", "LinkedHashMap or SortedMap");
            }
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                validateDeterministicShape(entry.getKey(), visited);
                validateDeterministicShape(entry.getValue(), visited);
            }
            return;
        }
        if (value instanceof Set<?> set) {
            if (!(set instanceof LinkedHashSet<?>) && !(set instanceof SortedSet<?>)) {
                throw unorderedCollection(value, "Set", "LinkedHashSet or SortedSet");
            }
            for (Object element : set) {
                validateDeterministicShape(element, visited);
            }
            return;
        }
        if (value instanceof Iterable<?> iterable) {
            for (Object element : iterable) {
                validateDeterministicShape(element, visited);
            }
            return;
        }
        if (value.getClass().isArray()) {
            for (int i = 0; i < Array.getLength(value); i++) {
                validateDeterministicShape(Array.get(value, i), visited);
            }
            return;
        }
        // JDK wrappers can hold a collection whose iteration order matters, so descend into them instead of
        // treating every java.* type as opaque. Other JDK types (dates, numbers, URIs, ...) hold no nested
        // collections and fall through to the early exit below.
        if (value instanceof Optional<?> optional) {
            if (optional.isPresent()) {
                validateDeterministicShape(optional.get(), visited);
            }
            return;
        }
        if (value instanceof AtomicReference<?> reference) {
            validateDeterministicShape(reference.get(), visited);
            return;
        }
        if (value instanceof AtomicReferenceArray<?> referenceArray) {
            for (int i = 0; i < referenceArray.length(); i++) {
                validateDeterministicShape(referenceArray.get(i), visited);
            }
            return;
        }
        if (value instanceof AtomicStampedReference<?> stamped) {
            validateDeterministicShape(stamped.getReference(), visited);
            return;
        }
        if (value instanceof AtomicMarkableReference<?> markable) {
            validateDeterministicShape(markable.getReference(), visited);
            return;
        }
        if (value instanceof Map.Entry<?, ?> entry) {
            validateDeterministicShape(entry.getKey(), visited);
            validateDeterministicShape(entry.getValue(), visited);
            return;
        }

        Class<?> type = value.getClass();
        if (type.getName().startsWith("java.")) {
            return;
        }
        for (Class<?> current = type; current != null && current != Object.class; current = current.getSuperclass()) {
            for (Field field : current.getDeclaredFields()) {
                if (Modifier.isStatic(field.getModifiers()) || Modifier.isTransient(field.getModifiers())
                        || field.isSynthetic()) {
                    continue;
                }
                try {
                    if (!field.trySetAccessible()) {
                        throw new CacheKeyEncodingException("Cannot inspect field '" + field.getName()
                                + "' of cache key class '" + type.getName()
                                + "' to guarantee deterministic encoding");
                    }
                    validateDeterministicShape(field.get(value), visited);
                } catch (IllegalAccessException | SecurityException e) {
                    throw new CacheKeyEncodingException(
                            "Cannot inspect cache key class '" + type.getName()
                                    + "' to guarantee deterministic encoding",
                            e);
                }
            }
        }
    }

    private static boolean isScalar(Class<?> type) {
        return type.isPrimitive() || type.isEnum() || Number.class.isAssignableFrom(type)
                || CharSequence.class.isAssignableFrom(type) || type == Boolean.class || type == Character.class
                || type == Class.class;
    }

    private static CacheKeyEncodingException unorderedCollection(Object collection, String kind, String orderedTypes) {
        return new CacheKeyEncodingException("Unordered " + kind + " of class '" + collection.getClass().getName()
                + "' cannot be used in a cache key because its iteration order is not deterministic. Use " + orderedTypes
                + " or another key shape with a defined iteration order.");
    }

    private static String cacheNameOf(DefaultCacheKey key) {
        try {
            Field field = DefaultCacheKey.class.getDeclaredField("cacheName");
            field.setAccessible(true);
            return (String) field.get(key);
        } catch (ReflectiveOperationException e) {
            throw new CacheKeyEncodingException(
                    "Cannot read the cache name of a DefaultCacheKey key: " + e.getMessage(), e);
        }
    }
}
