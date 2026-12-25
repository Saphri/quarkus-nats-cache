package io.quarkiverse.nats.cache.runtime.codec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The typed JSON bridge: the one conversion point between cached Java keys and values and the plain JSON
 * trees from which encoded keys and envelopes are built.
 *
 * <p>
 * The plain and typed Jackson mappers are private implementation details of the bridge. Instances are created
 * once per application from the application's {@link CacheTypeAllowList}, so stored type names are admitted
 * only through that application's type allow-list and applications in one JVM stay isolated.
 *
 * <p>
 * Every operation translates Jackson failures into {@link TypedJsonException}; callers translate that
 * unchecked exception into their own domain exception.
 */
public interface TypedJson {

    /**
     * Creates one typed JSON bridge for one application's type allow-list.
     *
     * @param allowList the classes the bridge may instantiate from a stored type name
     * @return a new bridge bound to that allow-list
     */
    static TypedJson create(CacheTypeAllowList allowList) {
        return new JacksonTypedJson(allowList);
    }

    /**
     * Parses stored JSON bytes into a plain tree.
     *
     * @param json the JSON bytes
     * @return the parsed tree
     * @throws TypedJsonException if the bytes are not valid JSON
     */
    JsonNode readTree(byte[] json);

    /**
     * Serializes a plain tree to JSON bytes.
     *
     * @param tree the tree to serialize
     * @return the JSON bytes
     * @throws TypedJsonException if the tree cannot be serialized
     */
    byte[] writeTree(JsonNode tree);

    /**
     * Creates a new empty plain object node.
     *
     * @return a new object node
     */
    ObjectNode createObjectNode();

    /**
     * Returns the JSON property name this bridge uses to carry stored type markers. Callers that build typed
     * trees explicitly (for types Jackson cannot reconstruct on its own) use this instead of hardcoding it.
     *
     * @return the type-marker property name
     */
    String typeProperty();

    /**
     * Serializes a typed Java value directly to its stored JSON bytes, embedding the type information needed
     * to restore its exact runtime class. Unlike the tree-based path this preserves the exact stored wire
     * shape (for example {@code BigDecimal} scale) of values written before the bridge existed.
     *
     * @param value the value, possibly {@code null}
     * @return the typed JSON bytes
     * @throws TypedJsonException if the value cannot be serialized
     */
    byte[] valueToBytes(Object value);

    /**
     * Deserializes stored typed JSON bytes directly back into the typed Java value they encode.
     *
     * @param json the stored typed JSON bytes
     * @return the decoded value, or {@code null} for JSON {@code null}
     * @throws TypedJsonException if the bytes cannot be decoded or name a class refused by the type allow-list
     */
    Object valueFromBytes(byte[] json);

    /**
     * Converts a typed Java value into a plain JSON tree, embedding the type information needed to restore
     * its exact runtime class.
     *
     * @param value the value, possibly {@code null}
     * @return the plain tree, with a JSON {@code null} node for a {@code null} value
     * @throws TypedJsonException if the value cannot be serialized
     */
    JsonNode valueToTree(Object value);

    /**
     * Converts a plain JSON tree back into the typed Java value it encodes.
     *
     * @param tree the tree to convert
     * @return the decoded value, or {@code null} for a JSON {@code null} node
     * @throws TypedJsonException if the tree cannot be decoded or names a class refused by the type allow-list
     */
    Object treeToValue(JsonNode tree);
}
