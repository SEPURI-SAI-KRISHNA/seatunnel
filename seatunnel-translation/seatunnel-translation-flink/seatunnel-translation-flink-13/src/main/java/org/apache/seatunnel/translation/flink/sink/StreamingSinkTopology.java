/*
 *  Licensed to the Apache Software Foundation (ASF) under one or more
 *  contributor license agreements.  See the NOTICE file distributed with
 *  this work for additional information regarding copyright ownership.
 *  The ASF licenses this file to You under the Apache License, Version 2.0
 *  (the "License"); you may not use this file except in compliance with
 *  the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package org.apache.seatunnel.translation.flink.sink;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.sink.Sink;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.runtime.operators.sink.CommittableTypeInformation;
import org.apache.flink.streaming.runtime.operators.sink.StatefulSinkWriterOperatorFactory;
import org.apache.flink.streaming.runtime.operators.sink.StatelessSinkWriterOperatorFactory;
import org.apache.flink.streaming.runtime.operators.sink.StreamingCommitterOperatorFactory;
import org.apache.flink.streaming.runtime.operators.sink.StreamingGlobalCommitterOperatorFactory;
import org.apache.flink.util.function.SerializableSupplier;

import java.io.IOException;

/**
 * Adds a sink to a job that runs in Flink 1.13's streaming runtime.
 *
 * <p>It builds the same operators as {@link DataStream#sinkTo(Sink)}, so the operator ids and the
 * state stay the same. The only difference is that the committers also commit when their input
 * ends.
 */
public final class StreamingSinkTopology {

    /** The state name that Flink passes for its former file sink. */
    private static final String PREVIOUS_SINK_STATE_NAME = "bucket-states";

    private StreamingSinkTopology() {}

    /** Adds the writer and the committers of the sink behind the given stream. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static <InputT, CommT> void sinkTo(
            DataStream<InputT> input, Sink<InputT, CommT, ?, ?> sink, String name, int parallelism)
            throws IOException {
        boolean localCommitter = sink.createCommitter().isPresent();
        boolean globalCommitter = sink.createGlobalCommitter().isPresent();
        if (!localCommitter && !globalCommitter) {
            input.sinkTo(sink).name(name).setParallelism(parallelism);
            return;
        }
        // Flink reads the type for the same check in DataStream#sinkTo.
        input.getType();
        TypeInformation<CommT> committableType =
                new CommittableTypeInformation(
                        CommitWrapper.class, new CommittableSerializerSupplier<>(sink));
        SingleOutputStreamOperator<CommT> output =
                input.transform(
                                "Sink Writer: " + name,
                                committableType,
                                sink.getWriterStateSerializer().isPresent()
                                        ? new StatefulSinkWriterOperatorFactory(
                                                sink, PREVIOUS_SINK_STATE_NAME)
                                        : new StatelessSinkWriterOperatorFactory(sink))
                        .setParallelism(parallelism);
        if (localCommitter) {
            output =
                    output.transform(
                                    "Sink Committer: " + name,
                                    committableType,
                                    new EndOfInputCommitOperatorFactory<>(
                                            new StreamingCommitterOperatorFactory<>(sink)))
                            .setParallelism(parallelism);
        }
        if (globalCommitter) {
            output.transform(
                            "Sink Global Committer: " + name,
                            committableType,
                            new EndOfInputCommitOperatorFactory(
                                    new StreamingGlobalCommitterOperatorFactory<>(sink)))
                    .forceNonParallel();
        }
    }

    /**
     * Returns the same serializer each time. Flink includes it in the hash code of an operator, and
     * would otherwise add the operator twice.
     */
    private static final class CommittableSerializerSupplier<CommT>
            implements SerializableSupplier<SimpleVersionedSerializer<CommT>> {

        private final Sink<?, CommT, ?, ?> sink;
        private transient SimpleVersionedSerializer<CommT> serializer;

        private CommittableSerializerSupplier(Sink<?, CommT, ?, ?> sink) {
            this.sink = sink;
        }

        @Override
        public SimpleVersionedSerializer<CommT> get() {
            if (serializer == null) {
                serializer =
                        sink.getCommittableSerializer()
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "The sink has a committer but no serializer for its commits"));
            }
            return serializer;
        }
    }
}
