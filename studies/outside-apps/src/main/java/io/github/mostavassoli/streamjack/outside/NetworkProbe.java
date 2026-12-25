package io.github.mostavassoli.streamjack.outside;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

/** Runs where an outside app would run and prints which {@code host:port} arguments it can connect to. */
public final class NetworkProbe {
    private NetworkProbe() {
    }

    public static void main(String[] args) {
        for (String address : args) {
            int colon = address.lastIndexOf(':');
            try (var socket = new Socket()) {
                socket.connect(new InetSocketAddress(address.substring(0, colon),
                        Integer.parseInt(address.substring(colon + 1))), 4000);
                System.out.println(address + " open");
            } catch (IOException | RuntimeException refused) {
                System.out.println(address + " closed");
            }
        }
    }
}
