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

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.jobgraph.SavepointConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

class StreamingSinkTopologyTest {

    private static final List<Long> COMMITTED = new CopyOnWriteArrayList<>();
    private static final Set<String> TRANSACTIONS = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void clearCommitted() {
        COMMITTED.clear();
        TRANSACTIONS.clear();
    }

    /** Kafka commits in the sink subtasks, other sinks with an aggregated committer in one task. */
    @ParameterizedTest
    @CsvSource({"Test,60000", "Kafka,60000", "Test,100", "Kafka,100"})
    void testBoundedJobCommitsItsLastRows(String pluginName, long checkpointInterval)
            throws Exception {
        createJob(pluginName, checkpointInterval, 100, new Configuration()).execute();
        assertEachRowCommittedOnce(100);
    }

    /** Rows that arrive after the savepoint belong to the job that resumes from it. */
    @Timeout(60)
    @ParameterizedTest
    @CsvSource({"Test,false", "Kafka,false", "Test,true", "Kafka,true"})
    void testJobResumesFromStopSavepoint(
            String pluginName, boolean drain, @TempDir Path savepointDirectory) throws Exception {
        JobClient stopped =
                createJob(pluginName, 100, 400, new Configuration()).executeAsync("stopped");
        while (COMMITTED.isEmpty()) {
            Thread.sleep(10);
        }
        String savepoint =
                stopped.stopWithSavepoint(drain, savepointDirectory.toUri().toString())
                        .get(30, TimeUnit.SECONDS);
        stopped.getJobExecutionResult().get(30, TimeUnit.SECONDS);
        Assertions.assertTrue(COMMITTED.size() < 400, "The job ended before the savepoint");

        Configuration configuration = new Configuration();
        configuration.set(SavepointConfigOptions.SAVEPOINT_PATH, savepoint);
        createJob(pluginName, 100, 400, configuration).execute();
        assertEachRowCommittedOnce(400);
    }

    private static StreamExecutionEnvironment createJob(
            String pluginName, long checkpointInterval, int rowCount, Configuration configuration)
            throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment(2, configuration);
        env.enableCheckpointing(checkpointInterval);
        DataStream<SeaTunnelRow> rows =
                env.fromSequence(1, rowCount)
                        .map(
                                value -> {
                                    Thread.sleep(5);
                                    return new SeaTunnelRow(new Object[] {value});
                                });
        StreamingSinkTopology.sinkTo(
                rows,
                new FlinkSink<>(new RecordingSink(pluginName), Collections.emptyList(), 2),
                "sink",
                2);
        return env;
    }

    private static void assertEachRowCommittedOnce(int rowCount) {
        Assertions.assertEquals(
                LongStream.rangeClosed(1, rowCount).boxed().collect(Collectors.toList()),
                COMMITTED.stream().sorted().collect(Collectors.toList()));
    }

    private static final class RecordingSink
            implements SeaTunnelSink<SeaTunnelRow, String, String, String> {
        private final String pluginName;

        private RecordingSink(String pluginName) {
            this.pluginName = pluginName;
        }

        @Override
        public String getPluginName() {
            return pluginName;
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, String> createWriter(SinkWriter.Context context) {
            return new RecordingWriter();
        }

        @Override
        public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
            return Optional.of(new RecordingCommitter());
        }

        @Override
        public Optional<Serializer<String>> getCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }
    }

    private static final class RecordingWriter implements SinkWriter<SeaTunnelRow, String, String> {
        private StringBuilder rows = new StringBuilder();

        @Override
        public void write(SeaTunnelRow element) {
            rows.append(element.getField(0)).append(',');
        }

        @Override
        public Optional<String> prepareCommit() {
            String commit = rows.toString();
            rows = new StringBuilder();
            return commit.isEmpty()
                    ? Optional.empty()
                    : Optional.of(UUID.randomUUID() + ":" + commit);
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }

    private static final class RecordingCommitter
            implements SinkAggregatedCommitter<String, String> {
        @Override
        public List<String> commit(List<String> commits) {
            for (String combined : commits) {
                for (String transaction : combined.split(";")) {
                    // Flink commits the transactions of a restored checkpoint again.
                    if (TRANSACTIONS.add(transaction)) {
                        for (String row : transaction.split(":")[1].split(",")) {
                            COMMITTED.add(Long.valueOf(row));
                        }
                    }
                }
            }
            return Collections.emptyList();
        }

        @Override
        public String combine(List<String> commits) {
            return String.join(";", commits);
        }

        @Override
        public void abort(List<String> commits) {}

        @Override
        public void close() {}
    }
}
