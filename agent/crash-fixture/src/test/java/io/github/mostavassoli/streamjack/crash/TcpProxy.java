package io.github.mostavassoli.streamjack.crash;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

/**
 * A loopback TCP forwarder between the agent and PostgreSQL, bound to 127.0.0.1 (the address in the agent's JDBC
 * URL). {@link #refuse()} drops every open connection and closes each new one at once, so the agent loses database
 * access quickly instead of hanging; {@link #forward()} restores it. The parent's own inspection connections go to the
 * database directly, not through this proxy.
 *
 * <p>The mode check and the registration of a new connection pair happen under the same lock as {@link #refuse()}
 * and {@link #close()}, so no pair accepted around a refusal can keep forwarding.
 */
final class TcpProxy implements AutoCloseable {

    private static final int CONNECT_TIMEOUT_MILLIS = 5_000;

    private final ServerSocket server;
    private final String targetHost;
    private final int targetPort;
    private final Object lock = new Object();
    private final List<Socket> open = new ArrayList<>();
    private final Thread acceptor;
    private boolean refusing;
    private boolean closed;

    TcpProxy(String targetHost, int targetPort) throws IOException {
        this.server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        this.acceptor = Thread.ofPlatform().daemon().name("tcp-proxy-accept").start(this::acceptLoop);
    }

    int port() {
        return server.getLocalPort();
    }

    /** Closes every forwarded connection and rejects new ones until {@link #forward()}. */
    void refuse() {
        synchronized (lock) {
            refusing = true;
            closeAllOpen();
        }
    }

    void forward() {
        synchronized (lock) {
            refusing = false;
        }
    }

    private void acceptLoop() {
        while (!server.isClosed()) {
            Socket client;
            try {
                client = server.accept();
            } catch (IOException e) {
                return;
            }
            if (isRefusing()) {
                closeQuietly(client);
                continue;
            }
            Socket upstream = new Socket();
            try {
                upstream.connect(new InetSocketAddress(targetHost, targetPort), CONNECT_TIMEOUT_MILLIS);
            } catch (IOException e) {
                closeQuietly(upstream);
                closeQuietly(client);
                continue;
            }
            synchronized (lock) {
                // A refusal or close may have happened while connecting upstream: then this pair never forwards.
                if (refusing || closed) {
                    closeQuietly(client);
                    closeQuietly(upstream);
                    continue;
                }
                open.add(client);
                open.add(upstream);
            }
            pipe(client, upstream);
            pipe(upstream, client);
        }
    }

    private boolean isRefusing() {
        synchronized (lock) {
            return refusing || closed;
        }
    }

    private void pipe(Socket from, Socket to) {
        Thread.ofPlatform().daemon().name("tcp-proxy-pipe").start(() -> {
            byte[] buffer = new byte[16_384];
            try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                for (int read; (read = in.read(buffer)) >= 0; ) {
                    out.write(buffer, 0, read);
                    out.flush();
                }
            } catch (IOException e) {
                // A dropped connection ends the pipe.
            } finally {
                closeQuietly(from);
                closeQuietly(to);
                synchronized (lock) {
                    open.remove(from);
                    open.remove(to);
                }
            }
        });
    }

    /** Must hold {@link #lock}. */
    private void closeAllOpen() {
        for (Socket socket : open) {
            closeQuietly(socket);
        }
        open.clear();
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // Already closed.
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (lock) {
            closed = true;
            closeAllOpen();
        }
        server.close();
        try {
            acceptor.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (acceptor.isAlive()) {
            throw new IllegalStateException("The proxy's accept thread did not stop");
        }
    }
}
