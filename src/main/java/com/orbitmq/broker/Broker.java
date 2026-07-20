package com.orbitmq.broker;

import com.orbitmq.log.Topic;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Broker {

    private final int port;
    private final Map<String, Topic> topics = new ConcurrentHashMap<>();
    private final ExecutorService connectionPool = Executors.newCachedThreadPool();

    public Broker(int port) {
        this.port = port;
    }

    public void start() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("OrbitMQ broker listening on port " + port);
            while (true) {
                Socket clientSocket = serverSocket.accept();
                connectionPool.submit(new ConnectionHandler(clientSocket, this));
            }
        }
    }

    public Topic getOrCreateTopic(String name, int numPartitions) {
        return topics.computeIfAbsent(name, n -> new Topic(n, numPartitions));
    }

    public Topic getTopic(String name) {
        return topics.get(name);
    }
    private final com.orbitmq.consumer.ConsumerOffsetTracker offsetTracker = new com.orbitmq.consumer.ConsumerOffsetTracker();

    public com.orbitmq.consumer.ConsumerOffsetTracker getOffsetTracker() {
        return offsetTracker;
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9092;
        new Broker(port).start();
    }
}