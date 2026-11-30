package io.github.mostavassoli.streamjack.sample;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PilotDockerEndpointTest {

    @ParameterizedTest
    @ValueSource(strings = {
        "npipe:////./pipe/docker_engine",
        "npipe:////./pipe/dockerDesktopLinuxEngine",
        "unix:///var/run/docker.sock",
        "tcp://127.0.0.1:2375",
        "tcp://localhost:2375"
    })
    void acceptsLocalDockerEndpoints(String endpoint) {
        assertThat(PilotIT.isLocalEngine(URI.create(endpoint))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "npipe:////other-host/pipe/docker_engine",
        "npipe://other-host//./pipe/docker_engine",
        "npipe:////./pipe/%2Fother-host",
        "tcp://other-host:2375",
        "ssh://other-host"
    })
    void rejectsRemoteOrAmbiguousDockerEndpoints(String endpoint) {
        assertThat(PilotIT.isLocalEngine(URI.create(endpoint))).isFalse();
    }
}
