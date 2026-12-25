package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.message.ResponseHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.requests.RequestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The proxy between plain sockets. The test plays both the app and the broker, so the order is always the same. */
@Timeout(30)
class CommitProxyTest {
    private static final short COMMIT_VERSION = 8;
    /** From this version on, a topic is named by its ID. */
    private static final short COMMIT_BY_ID = 10;
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final int SILENCE_MILLIS = 300;

    private ServerSocket broker;
    private CommitProxy proxy;
    private int port;

    @BeforeEach
    void listen() throws IOException {
        broker = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
        try (var free = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = free.getLocalPort();
        }
    }

    @AfterEach
    void close() throws IOException {
        if (proxy != null) {
            proxy.close();
        }
        broker.close();
    }

    @Test
    void holdsBackTheCommitForAKillBeforeIt() throws Exception {
        var killed = new CountDownLatch(1);
        start(new CommitProxy.Target(true, 2), offset -> {
            assertEquals(3, offset);
            killed.countDown();
        });
        var link = connect();
        link.app.send(commit(1, "group", "in", 0, 1));
        link.kafka.receive();
        link.kafka.send(answer(1, "in", 0, (short) 0));
        link.app.receive();
        // Past the planned offset, as with an app that commits on a timer.
        link.app.send(commit(2, "group", "in", 0, 3));
        assertTrue(killed.await(10, TimeUnit.SECONDS));
        assertTrue(link.kafka.ended(), "the commit must not reach Kafka");
        assertTrue(link.app.ended());
        assertEquals(List.of(1L), proxy.commits());
        assertEquals(List.of(), proxy.problems());
    }

    @Test
    void holdsBackTheAnswerForAKillAfterTheCommit() throws Exception {
        var killed = new CountDownLatch(1);
        start(new CommitProxy.Target(false, 1), offset -> killed.countDown());
        var link = connect();
        link.app.send(commit(1, "group", "in", 0, 1));
        link.kafka.receive();
        link.kafka.send(answer(1, "in", 0, (short) 0));
        assertTrue(killed.await(10, TimeUnit.SECONDS));
        assertTrue(link.app.ended(), "the app must not see the answer");
        assertEquals(List.of(1L), proxy.commits());
    }

    @Test
    void letsNothingElsePassDuringTheKill() throws Exception {
        var killing = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        start(new CommitProxy.Target(true, 1), offset -> {
            killing.countDown();
            await(finish);
        });
        var output = connect();
        var link = connect();
        link.app.send(commit(1, "group", "in", 0, 1));
        assertTrue(killing.await(10, TimeUnit.SECONDS));
        output.app.send(other(7));
        assertTrue(output.kafka.silent(), "nothing may reach Kafka while the app is being killed");
        finish.countDown();
        assertTrue(output.kafka.ended(), "nor afterwards");
    }

    @Test
    void ignoresACommitThatWaitedOnAConnectionThatHasEnded() throws Exception {
        var killed = new CountDownLatch(1);
        start(new CommitProxy.Target(true, 2), offset -> killed.countDown());
        var first = connect();
        var second = connect();
        first.app.send(commit(1, "group", "in", 0, 1));
        first.kafka.receive();
        second.app.send(commit(1, "group", "in", 0, 2));
        assertTrue(second.kafka.silent(), "only one commit may be on its way");
        second.kafka.socket.close();
        assertTrue(second.app.ended());

        first.kafka.send(answer(1, "in", 0, (short) 0));
        first.app.receive();
        assertFalse(killed.await(SILENCE_MILLIS, TimeUnit.MILLISECONDS));

        first.app.send(commit(2, "group", "in", 0, 2));
        assertTrue(killed.await(10, TimeUnit.SECONDS), "a real commit must still be caught");
    }

    @Test
    void countsOnlyAcceptedCommitsOfTheWatchedPartition() throws Exception {
        start(null, offset -> fail("no kill was asked for"));
        var link = connect();
        for (byte[][] exchange : new byte[][][] {
                {commit(1, "other", "in", 0, 5), answer(1, "in", 0, (short) 0)},
                {commit(2, "group", "elsewhere", 0, 6), answer(2, "elsewhere", 0, (short) 0)},
                {commit(3, "group", "in", 1, 7), answer(3, "in", 1, (short) 0)},
                {commit(4, "group", "in", 0, 8), answer(4, "in", 0, (short) 25)},
                {commit(5, "group", "in", 0, 9), answer(5, "in", 0, (short) 0)}}) {
            link.app.send(exchange[0]);
            assertArrayEquals(exchange[0], link.kafka.receive());
            link.kafka.send(exchange[1]);
            assertArrayEquals(exchange[1], link.app.receive());
        }
        assertEquals(List.of(9L), proxy.commits());
    }

    @Test
    void knowsTheTopicByItsId() throws Exception {
        start(null, offset -> fail("no kill was asked for"));
        var link = connect();
        long offset = 1;
        for (var id : List.of(Uuid.randomUuid(), TOPIC_ID)) {
            link.app.send(request(ApiKeys.OFFSET_COMMIT, COMMIT_BY_ID, 1, new OffsetCommitRequestData().setGroupId("group")
                    .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic().setTopicId(id).setPartitions(
                            List.of(new OffsetCommitRequestData.OffsetCommitRequestPartition().setCommittedOffset(offset++)))))));
            link.kafka.receive();
            link.kafka.send(bytes(RequestUtils.serialize(new ResponseHeaderData().setCorrelationId(1),
                    ApiKeys.OFFSET_COMMIT.responseHeaderVersion(COMMIT_BY_ID), new OffsetCommitResponseData().setTopics(List.of(
                            new OffsetCommitResponseData.OffsetCommitResponseTopic().setTopicId(id).setPartitions(List.of(
                                    new OffsetCommitResponseData.OffsetCommitResponsePartition())))), COMMIT_BY_ID)));
            link.app.receive();
        }
        assertEquals(List.of(2L), proxy.commits());
    }

    /** The broker accepts the connection but never reads, so a big commit cannot be passed on. */
    @Test
    void canBeAskedAndClosedWhileKafkaDoesNotRead() throws Exception {
        start(null, offset -> fail("no kill was asked for"));
        var link = connect();
        var partitions = java.util.stream.IntStream.range(0, 1_000_000).mapToObj(partition ->
                new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(partition)).toList();
        var big = request(ApiKeys.OFFSET_COMMIT, COMMIT_VERSION, 1, new OffsetCommitRequestData().setGroupId("group")
                .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName("in").setPartitions(partitions))));
        link.app.send(big);
        Thread.sleep(2 * SILENCE_MILLIS);
        assertTimeoutPreemptively(java.time.Duration.ofSeconds(5), () -> {
            assertEquals(List.of(), proxy.commits());
            proxy.close();
        });
        assertTrue(link.app.ended());
    }

    @Test
    void noticesTransactionsButNotEveryIdempotentProducer() throws Exception {
        start(null, offset -> fail("no kill was asked for"));
        var link = connect();
        link.app.send(producer(1, null));
        link.kafka.receive();
        assertEquals(List.of(), proxy.problems());
        link.app.send(producer(2, "tx"));
        link.kafka.receive();
        assertEquals(List.of("The app uses transactions, which explore does not support"), proxy.problems());
    }

    @Test
    void reportsTrafficThatIsNotKafka() throws Exception {
        start(null, offset -> fail("no kill was asked for"));
        var link = connect();
        link.app.socket.getOutputStream().write(new byte[] {22, 3, 1, 2, 0, 1, 0, 1});
        assertTrue(link.app.ended());
        assertEquals(1, proxy.problems().size());
    }

    private void start(CommitProxy.Target target, CommitProxy.OnHit onHit) throws IOException {
        proxy = new CommitProxy(port, broker.getLocalPort(), "group", "in", TOPIC_ID.toString(), target, onHit);
    }

    private record Link(Peer app, Peer kafka) {
    }

    private Link connect() throws IOException {
        var app = new Socket("127.0.0.1", port);
        return new Link(new Peer(app), new Peer(broker.accept()));
    }

    private record Peer(Socket socket) {
        void send(byte[] frame) throws IOException {
            socket.getOutputStream().write(ByteBuffer.allocate(4 + frame.length).putInt(frame.length).put(frame).array());
        }

        byte[] receive() throws IOException {
            socket.setSoTimeout(10_000);
            var in = new DataInputStream(socket.getInputStream());
            return in.readNBytes(in.readInt());
        }

        boolean silent() throws IOException {
            socket.setSoTimeout(SILENCE_MILLIS);
            try {
                socket.getInputStream().read();
                return false;
            } catch (java.net.SocketTimeoutException nothing) {
                return true;
            }
        }

        /** True if the connection ends without another byte. */
        boolean ended() throws IOException {
            socket.setSoTimeout(10_000);
            try {
                return socket.getInputStream().read() == -1;
            } catch (java.net.SocketTimeoutException stillOpen) {
                return false;
            } catch (IOException reset) {
                return true;
            }
        }
    }

    private static byte[] commit(int id, String group, String topic, int partition, long offset) {
        var data = new OffsetCommitRequestData().setGroupId(group).setTopics(List.of(
                new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(topic).setPartitions(List.of(
                        new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(partition)
                                .setCommittedOffset(offset)))));
        return request(ApiKeys.OFFSET_COMMIT, COMMIT_VERSION, id, data);
    }

    private static byte[] producer(int id, String transactionalId) {
        return request(ApiKeys.INIT_PRODUCER_ID, (short) 4, id, new InitProducerIdRequestData()
                .setTransactionalId(transactionalId).setTransactionTimeoutMs(1000));
    }

    /** Any request that the proxy does not read. */
    private static byte[] other(int id) {
        return ByteBuffer.allocate(8).putShort(ApiKeys.PRODUCE.id).putShort((short) 9).putInt(id).array();
    }

    private static byte[] request(ApiKeys api, short version, int id, ApiMessage data) {
        var header = new RequestHeaderData().setRequestApiKey(api.id).setRequestApiVersion(version).setCorrelationId(id)
                .setClientId("app");
        return bytes(RequestUtils.serialize(header, api.requestHeaderVersion(version), data, version));
    }

    private static byte[] answer(int id, String topic, int partition, short error) {
        var data = new OffsetCommitResponseData().setTopics(List.of(
                new OffsetCommitResponseData.OffsetCommitResponseTopic().setName(topic).setPartitions(List.of(
                        new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(partition)
                                .setErrorCode(error)))));
        return bytes(RequestUtils.serialize(new ResponseHeaderData().setCorrelationId(id),
                ApiKeys.OFFSET_COMMIT.responseHeaderVersion(COMMIT_VERSION), data, COMMIT_VERSION));
    }

    private static byte[] bytes(ByteBuffer buffer) {
        var bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException stopped) {
            throw new IllegalStateException(stopped);
        }
    }
}
