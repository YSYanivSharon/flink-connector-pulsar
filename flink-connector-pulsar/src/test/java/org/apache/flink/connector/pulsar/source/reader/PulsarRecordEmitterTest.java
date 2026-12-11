/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.pulsar.source.reader;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.pulsar.source.enumerator.cursor.StopCursor;
import org.apache.flink.connector.pulsar.source.enumerator.topic.TopicPartition;
import org.apache.flink.connector.pulsar.source.reader.deserializer.PulsarDeserializationSchema;
import org.apache.flink.connector.pulsar.source.split.PulsarPartitionSplit;
import org.apache.flink.connector.pulsar.source.split.PulsarPartitionSplitState;
import org.apache.flink.util.Collector;

import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Unit test for the watermark handling of {@link PulsarRecordEmitter}. */
class PulsarRecordEmitterTest {

    private static final String PROPERTY = "nes-watermark";

    @Test
    void emitsWatermarkOneBelowPropertyAfterRows() throws Exception {
        Recorder output = new Recorder();
        PulsarRecordEmitter<String> emitter = emitter(PROPERTY);
        PulsarPartitionSplitState state = state();

        emitter.emitRecord(message("r1,r2", "1000"), output, state);

        assertThat(output.events).containsExactly("r1", "r2", "wm999");
    }

    @Test
    void emitsWatermarkOneBelowProperty() throws Exception {
        Recorder output = new Recorder();
        PulsarRecordEmitter<String> emitter = emitter(PROPERTY);
        PulsarPartitionSplitState state = state();

        emitter.emitRecord(message("a", "1000", 1000), output, state);
        emitter.emitRecord(message("b", null, 1000), output, state);

        assertThat(output.events).containsExactly("a@1000", "wm999", "b@1000");
        assertThat(output.lastWatermark).isLessThan(output.lastRecordTimestamp);
    }

    @Test
    void tracksWatermarkPerSplit() throws Exception {
        Recorder outputA = new Recorder();
        Recorder outputB = new Recorder();
        PulsarRecordEmitter<String> emitter = emitter(PROPERTY);

        emitter.emitRecord(message("a", "1000"), outputA, state());
        emitter.emitRecord(message("b", "500"), outputB, state());

        assertThat(outputA.events).containsExactly("a", "wm999");
        assertThat(outputB.events).containsExactly("b", "wm499");
    }

    @Test
    void ignoresMalformedProperty() throws Exception {
        Recorder output = new Recorder();
        PulsarRecordEmitter<String> emitter = emitter(PROPERTY);
        PulsarPartitionSplitState state = state();

        emitter.emitRecord(message("r1", "abc"), output, state);
        emitter.emitRecord(message("r2", "abc"), output, state);

        assertThat(output.events).containsExactly("r1", "r2");
    }

    @Test
    void ignoresMissingProperty() throws Exception {
        Recorder output = new Recorder();

        emitter(PROPERTY).emitRecord(message("r1", null), output, state());

        assertThat(output.events).containsExactly("r1");
    }

    @Test
    void ignoresNonIncreasingProperty() throws Exception {
        Recorder output = new Recorder();
        PulsarRecordEmitter<String> emitter = emitter(PROPERTY);
        PulsarPartitionSplitState state = state();

        emitter.emitRecord(message("a", "1000"), output, state);
        emitter.emitRecord(message("b", "900"), output, state);
        emitter.emitRecord(message("c", "1000"), output, state);

        assertThat(output.events).containsExactly("a", "wm999", "b", "c");
    }

    @Test
    void ignoresPropertyWhenNotConfigured() throws Exception {
        Recorder output = new Recorder();

        emitter(null).emitRecord(message("r1", "1000"), output, state());

        assertThat(output.events).containsExactly("r1");
    }

    private static PulsarRecordEmitter<String> emitter(String watermarkProperty) {
        return new PulsarRecordEmitter<>(new SplitByComma(), watermarkProperty);
    }

    private static PulsarPartitionSplitState state() {
        return new PulsarPartitionSplitState(
                new PulsarPartitionSplit(new TopicPartition("topic", 0), StopCursor.never()));
    }

    private static Message<byte[]> message(String rows, String watermark) {
        return message(rows, watermark, 0);
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message(String rows, String watermark, long eventTime) {
        Message<byte[]> message = mock(Message.class);
        when(message.getEventTime()).thenReturn(eventTime);
        when(message.getValue()).thenReturn(rows.getBytes());
        when(message.getData()).thenReturn(rows.getBytes());
        when(message.getMessageId()).thenReturn(MessageId.earliest);
        when(message.getProperty(PROPERTY)).thenReturn(watermark);
        return message;
    }

    private static class SplitByComma implements PulsarDeserializationSchema<String> {
        @Override
        public void deserialize(Message<byte[]> message, Collector<String> out) {
            for (String row : new String(message.getData()).split(",")) {
                out.collect(row);
            }
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static class Recorder implements SourceOutput<String> {
        final List<String> events = new ArrayList<>();
        long lastWatermark = Long.MIN_VALUE;
        long lastRecordTimestamp = Long.MIN_VALUE;

        @Override
        public void collect(String record) {
            events.add(record);
        }

        @Override
        public void collect(String record, long timestamp) {
            lastRecordTimestamp = timestamp;
            events.add(record + "@" + timestamp);
        }

        @Override
        public void emitWatermark(Watermark watermark) {
            lastWatermark = watermark.getTimestamp();
            events.add("wm" + watermark.getTimestamp());
        }

        @Override
        public void markIdle() {}

        @Override
        public void markActive() {}
    }
}
