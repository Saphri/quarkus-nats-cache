package io.quarkiverse.nats.cache.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.logging.LogRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/**
 * Quarkus 4 splits {@code io.quarkus.cache} across {@code quarkus-cache-api} (API) and {@code quarkus-cache}
 * (runtime), so Arc's split-package detection warns on every build of an app using this extension. The
 * deployment suppresses exactly that package; no {@code SplitPackageProcessor} warning mentioning it may
 * appear, even in an app with no caches configured.
 */
public class BucketSplitPackageSuppressedTest {

    @RegisterExtension
    static final QuarkusExtensionTest unitTest = new QuarkusExtensionTest()
            .withEmptyApplication()
            // Capture only split-package warnings; by default no log records are retained.
            .setLogRecordPredicate(record -> record.getLoggerName() != null
                    && record.getLoggerName().contains("SplitPackageProcessor"))
            .assertLogRecords(records -> assertThat(records)
                    .filteredOn(BucketSplitPackageSuppressedTest::isQuarkusCacheSplitWarning)
                    .isEmpty());

    private static boolean isQuarkusCacheSplitWarning(LogRecord record) {
        if (record.getLoggerName() == null || !record.getLoggerName().contains("SplitPackageProcessor")) {
            return false;
        }
        if (record.getMessage() != null && record.getMessage().contains("io.quarkus.cache")) {
            return true;
        }
        if (record.getParameters() != null) {
            for (Object parameter : record.getParameters()) {
                if (parameter != null && parameter.toString().contains("io.quarkus.cache")) {
                    return true;
                }
            }
        }
        return false;
    }

    @Test
    void noSplitPackageWarningForQuarkusCache() {
    }
}
