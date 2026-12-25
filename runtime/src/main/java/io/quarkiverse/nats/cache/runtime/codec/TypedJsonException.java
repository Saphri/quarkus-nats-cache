package io.quarkiverse.nats.cache.runtime.codec;

/**
 * Thrown when the typed JSON bridge cannot parse, serialize, or convert a value or tree.
 * Codecs translate it into their domain-specific cache key or cache value exceptions.
 */
public class TypedJsonException extends RuntimeException {

    public TypedJsonException(String message, Throwable cause) {
        super(message, cause);
    }
}
