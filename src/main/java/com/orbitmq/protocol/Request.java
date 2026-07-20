package com.orbitmq.protocol;
public sealed interface Request permits Request.Produce, Request.Fetch, Request.CreateTopic,
        Request.FetchForGroup, Request.CommitOffset {

    record Produce(String topic, int partition, byte[] key, byte[] value) implements Request {}
    record Fetch(String topic, int partition, long offset, int maxBytes) implements Request {}
    record CreateTopic(String topic, int numPartitions) implements Request {}

    record FetchForGroup(String groupId, String topic, int partition, int maxBytes) implements Request {}
    record CommitOffset(String groupId, String topic, int partition, long offset) implements Request {}
}