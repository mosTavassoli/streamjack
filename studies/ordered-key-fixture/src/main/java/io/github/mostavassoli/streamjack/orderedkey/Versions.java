package io.github.mostavassoli.streamjack.orderedkey;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.utils.AppInfoParser;

/** The library versions this fixture actually resolved, read from the classpath rather than from the build file. */
public final class Versions {

    /** The stack registered in studies/ordered-key-fixture/ordered-key-crash-plan.md. */
    public static final String EXPECTED_QUARKUS = "4.0.0.CR1";
    public static final String EXPECTED_SMALLRYE_KAFKA = "5.0.0-RC2";

    private Versions() {
    }

    public static Map<String, String> resolved() {
        Map<String, String> versions = new LinkedHashMap<>();
        versions.put("quarkus-core", pomVersion("io.quarkus", "quarkus-core"));
        versions.put("smallrye-reactive-messaging-kafka",
                pomVersion("io.smallrye.reactive", "smallrye-reactive-messaging-kafka"));
        versions.put("kafka-clients", AppInfoParser.getVersion());
        versions.put("java", System.getProperty("java.version"));
        return versions;
    }

    static String pomVersion(String groupId, String artifactId) {
        String resource = "META-INF/maven/" + groupId + "/" + artifactId + "/pom.properties";
        try (InputStream in = Versions.class.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                return "unknown";
            }
            Properties properties = new Properties();
            properties.load(in);
            return properties.getProperty("version", "unknown");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
