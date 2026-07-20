package com.orbitmq.client;

import com.orbitmq.protocol.ProtocolCodec;
import com.orbitmq.protocol.Request;
import com.orbitmq.protocol.Response;

import java.io.*;
import java.net.Socket;

public class ProducerClient {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    public ProducerClient(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    public long send(String topic, int partition, byte[] key, byte[] value) throws IOException {
        Request request = new Request.Produce(topic, partition, key, value);
        byte[] frame = ProtocolCodec.encodeRequest(request);
        out.write(frame);
        out.flush();

        byte tag = in.readByte();
        if (tag == 0) { // ack
            return in.readLong();
        } else if (tag == 1) { // error
            int len = in.readInt();
            byte[] msg = new byte[len];
            in.readFully(msg);
            throw new IOException("Broker error: " + new String(msg));
        } else {
            throw new IOException("Unexpected response tag: " + tag);
        }
    }

    public void close() throws IOException {
        socket.close();
    }

    public static void main(String[] args) throws IOException {
        ProducerClient client = new ProducerClient("localhost", 9092);

        long offset = client.send("orders", 0, "order-1".getBytes(), "pizza x2".getBytes());
        System.out.println("Message stored at offset: " + offset);

        offset = client.send("orders", 0, "order-2".getBytes(), "burger x1".getBytes());
        System.out.println("Message stored at offset: " + offset);

        client.close();
    }
}