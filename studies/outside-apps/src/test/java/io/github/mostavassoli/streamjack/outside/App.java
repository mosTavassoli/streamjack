package io.github.mostavassoli.streamjack.outside;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** One app under test: how to start it, what to send it, and how to read its result. */
interface App {
    /** Names that belong to one run. The app reaches Kafka only at {@code bootstrap}. */
    record Names(String id, String bootstrap) {
        String topic(String role) {
            return role + "-" + id;
        }

        String group() {
            return "app-" + id;
        }

        String input() {
            return topic("in");
        }
    }

    record Message(String key, String value) {
    }

    String name();

    /** Stages of the app's Dockerfile that become images of their own. Empty: the last stage is the only image. */
    default List<String> imageTargets() {
        return List.of();
    }

    int inputPartitions();

    /** A bounded sync reads a preloaded topic and exits when it has finished. */
    default boolean bounded() {
        return false;
    }

    /** Roles of further topics, created with one partition each. */
    List<String> otherTopics();

    /** Starts what the app needs next to it, before the app. It keeps running when the app is killed. */
    default void startServices(Names names, Harness harness) throws Exception {
    }

    /** Options for {@code docker create}, such as environment variables. */
    default List<String> options(Names names) {
        return List.of();
    }

    List<String> imageAndCommand(Names names);

    /** Called after the container was created and before it starts, for example to copy a configuration file into it. */
    default void prepare(String container, Names names) throws Exception {
    }

    /** Sent in this order, spread over the partitions in turn. */
    List<Message> messages();

    /** Time between two messages. An app that commits on a timer needs some, or it makes only one commit. */
    Duration pace();

    /** Longer than the slowest record, or a late duplicate could be missed. */
    Duration quiet();

    /** How long to wait for a missing result. Longer than the slowest retry. */
    Duration patience();

    /** For each message key, how many correct final results exist now. */
    Map<String, Integer> results(Names names, Harness harness) throws Exception;

    /** Keys with a wrong final result. A result that only exists twice is a problem only if the app promises otherwise. */
    default List<String> problems(Harness.Run run) {
        return run.lost();
    }
}
