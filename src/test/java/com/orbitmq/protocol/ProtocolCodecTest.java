package com.orbitmq.protocol;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolCodecTest {
    @Test
    void encodesAndDecodesProduceRequest() {
        // topic="orders", partition=0, key="k1", value="v1"
        // assert round-trip through ProtocolCodec.encode/decode
    }
}