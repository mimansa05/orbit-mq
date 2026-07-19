package com.orbitmq.log;

public record Record(long offset, byte[] key, byte[] value, long timestamp) {}