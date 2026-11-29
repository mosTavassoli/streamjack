package io.github.mostavassoli.streamjack.sample.action;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/** The owner of the simulated callback row. Repeated deliveries do not change the business key. */
public final class PostgresFollowUpStore {

    private static final String CALLBACK = "callback";
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");
    private static final Pattern SHA_256 = Pattern.compile("[0-9a-f]{64}");
    private static final String INSERT = """
            INSERT INTO support_follow_up (ticket_id, message_id, customer_id, action_kind, source_sha256)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (ticket_id, message_id) DO NOTHING
            """;
    private static final String SELECT = """
            SELECT customer_id, action_kind, source_sha256
            FROM support_follow_up
            WHERE ticket_id = ? AND message_id = ?
            """;

    public record BusinessKey(String ticketId, String messageId) {
        public BusinessKey {
            requireId(ticketId, "ticketId");
            requireId(messageId, "messageId");
        }
    }

    public record ActionData(String customerId, String sourceDigest) {
        public ActionData {
            requireId(customerId, "customerId");
            if (sourceDigest == null || !SHA_256.matcher(sourceDigest).matches()) {
                throw new IllegalArgumentException("sourceDigest must be a lowercase SHA-256 hex string");
            }
        }

        /** Hashes the original message, not model-generated text, without storing either field. */
        public static ActionData fromMessage(String customerId, String subject, String body) {
            MessageDigest sha256;
            try {
                sha256 = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
            digestField(sha256, subject, "subject");
            digestField(sha256, body, "body");
            return new ActionData(customerId, HexFormat.of().formatHex(sha256.digest()));
        }
    }

    public enum CreateResult {
        CREATED,
        ALREADY_RECORDED,
        IDENTITY_CONFLICT
    }

    private final DataSource dataSource;
    private final Runnable afterInsert;

    public PostgresFollowUpStore(DataSource dataSource) {
        this(dataSource, () -> {});
    }

    /** Test checkpoint after a successful insert, with the transaction still open. */
    PostgresFollowUpStore(DataSource dataSource, Runnable afterInsert) {
        this.dataSource = Objects.requireNonNull(dataSource);
        this.afterInsert = Objects.requireNonNull(afterInsert);
    }

    /**
     * Returns an outcome only after commit. An exception does not tell the caller whether a commit took effect;
     * retrying the same key and data in a new transaction is safe while the row is retained.
     */
    public CreateResult createCallback(BusinessKey key, ActionData data) throws SQLException {
        Objects.requireNonNull(key);
        Objects.requireNonNull(data);
        try (var connection = dataSource.getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                CreateResult result;
                if (insert(connection, key, data)) {
                    afterInsert.run();
                    result = CreateResult.CREATED;
                } else {
                    result = classifyExisting(connection, key, data);
                }
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        }
    }

    /**
     * Checks that the committed schema (db/follow-up-schema.sql) was provisioned: the table exists and its primary key
     * is exactly (ticket_id, message_id). The runtime never creates or alters the table.
     *
     * @throws IllegalStateException if it is missing or differs
     */
    public static void verifySchema(DataSource dataSource) throws SQLException {
        try (var connection = dataSource.getConnection();
             var statement = connection.prepareStatement("""
                     SELECT a.attname
                     FROM pg_index i
                     JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                     WHERE i.indrelid = to_regclass('support_follow_up') AND i.indisprimary
                     ORDER BY array_position(i.indkey, a.attnum)
                     """);
             var result = statement.executeQuery()) {
            var columns = new java.util.ArrayList<String>();
            while (result.next()) {
                columns.add(result.getString(1));
            }
            if (!columns.equals(java.util.List.of("ticket_id", "message_id"))) {
                throw new IllegalStateException(
                        "support_follow_up is missing or its primary key is not (ticket_id, message_id): " + columns);
            }
        }
    }

    private static boolean insert(Connection connection, BusinessKey key, ActionData data) throws SQLException {
        try (var statement = connection.prepareStatement(INSERT)) {
            statement.setString(1, key.ticketId());
            statement.setString(2, key.messageId());
            statement.setString(3, data.customerId());
            statement.setString(4, CALLBACK);
            statement.setString(5, data.sourceDigest());
            return statement.executeUpdate() == 1;
        }
    }

    private static CreateResult classifyExisting(Connection connection, BusinessKey key, ActionData data)
            throws SQLException {
        // If INSERT waited on another writer, its snapshot may not contain the winning row. At READ COMMITTED,
        // this separate statement takes a fresh snapshot after the winner has committed.
        try (var statement = connection.prepareStatement(SELECT)) {
            statement.setString(1, key.ticketId());
            statement.setString(2, key.messageId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    throw new SQLException("Callback row disappeared after a key collision");
                }
                return data.customerId().equals(row.getString("customer_id"))
                        && CALLBACK.equals(row.getString("action_kind"))
                        && data.sourceDigest().equals(row.getString("source_sha256"))
                        ? CreateResult.ALREADY_RECORDED : CreateResult.IDENTITY_CONFLICT;
            }
        }
    }

    private static void requireId(String value, String field) {
        if (value == null || !ID.matcher(value).matches()) {
            throw new IllegalArgumentException(field + " must be a valid identifier (1 to 128 ASCII characters)");
        }
    }

    private static void digestField(MessageDigest digest, String value, String field) {
        Objects.requireNonNull(value, field);
        try {
            // Reject malformed Unicode rather than letting replacement bytes give distinct inputs the same encoding.
            ByteBuffer utf8 = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(value));
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(utf8.remaining()).array());
            digest.update(utf8);
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(field + " cannot be encoded as UTF-8", e);
        }
    }
}
