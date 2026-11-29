package io.github.mostavassoli.streamjack.sample.followup;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.util.Map;
import java.util.Objects;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** A disposable PostgreSQL with the committed follow-up schema provisioned, as an operator would before startup. */
public final class PostgresTestResource implements QuarkusTestResourceLifecycleManager {

    private PostgreSQLContainer postgres;

    @Override
    public Map<String, String> start() {
        postgres = new PostgreSQLContainer("postgres:17.11-alpine")
                .withCreateContainerCmdModifier(command -> {
                    Ports ports = new Ports();
                    ports.bind(ExposedPort.tcp(5432), Ports.Binding.bindIp("127.0.0.1"));
                    command.getHostConfig().withPortBindings(ports);
                });
        postgres.start();
        try (var schema = Objects.requireNonNull(
                     PostgresTestResource.class.getResourceAsStream("/db/follow-up-schema.sql"));
             var connection = DriverManager.getConnection(
                     postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var statement = connection.createStatement()) {
            statement.execute(new String(schema.readAllBytes(), StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("Cannot provision the follow-up schema", e);
        }
        return Map.of(
                "streamjack.agent.follow-up-db.url", postgres.getJdbcUrl(),
                "streamjack.agent.follow-up-db.user", postgres.getUsername(),
                "streamjack.agent.follow-up-db.password", postgres.getPassword());
    }

    @Override
    public void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }
}
