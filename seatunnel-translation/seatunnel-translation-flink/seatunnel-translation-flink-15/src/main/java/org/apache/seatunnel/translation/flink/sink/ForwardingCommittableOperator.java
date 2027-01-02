/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.translation.flink.sink;

import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableSummary;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializer;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

/**
 * Sends the committables of a sink without a local committer straight to the global committer.
 *
 * <p>Flink's committer operator holds them until a checkpoint completes. For the last ones that is
 * after the input of the global committer has ended, so Flink drops them there and they are never
 * committed. The global committer still commits them only when their checkpoint has completed.
 */
final class ForwardingCommittableOperator<T>
        extends DelegatingCommitterOperator<CommittableMessage<T>, CommittableMessage<T>> {
    private final Output<StreamRecord<CommittableMessage<T>>> output;
    private long lastCheckpoint = -1;

    ForwardingCommittableOperator(
            OneInputStreamOperator<CommittableMessage<T>, CommittableMessage<T>> delegate,
            Output<StreamRecord<CommittableMessage<T>>> output) {
        super(delegate);
        this.output = output;
    }

    public void initializeState(StreamTaskStateInitializer initializer) throws Exception {
        super.initializeState(initializer);
        lastCheckpoint = restoredCheckpoint;
    }

    public void processElement(StreamRecord<CommittableMessage<T>> element) {
        CommittableMessage<T> message = element.getValue();
        if (message.getCheckpointId().orElse(Long.MAX_VALUE) == Long.MAX_VALUE) {
            message = withCheckpoint(message, lastCheckpoint + 1);
        }
        output.collect(new StreamRecord<>(message));
    }

    /**
     * Gives an end-of-input committable the id of the next checkpoint, which is the first one that
     * contains it. Flink cannot restore end-of-input committables if their subtask ends again after
     * a restart (FLINK-25920).
     */
    private static <T> CommittableMessage<T> withCheckpoint(
            CommittableMessage<T> message, long checkpoint) {
        if (message instanceof CommittableSummary) {
            CommittableSummary<T> summary = (CommittableSummary<T>) message;
            return new CommittableSummary<>(
                    summary.getSubtaskId(),
                    summary.getNumberOfSubtasks(),
                    checkpoint,
                    summary.getNumberOfCommittables(),
                    summary.getNumberOfPendingCommittables(),
                    summary.getNumberOfFailedCommittables());
        }
        CommittableWithLineage<T> committable = (CommittableWithLineage<T>) message;
        return new CommittableWithLineage<>(
                committable.getCommittable(), checkpoint, committable.getSubtaskId());
    }

    public void endInput() throws Exception {
        super.endInput();
        // The delegate only holds committables restored from a state of an older version.
        delegate.notifyCheckpointComplete(Long.MAX_VALUE);
    }

    public OperatorSnapshotFutures snapshotState(
            long checkpoint,
            long timestamp,
            CheckpointOptions options,
            CheckpointStreamFactory factory)
            throws Exception {
        lastCheckpoint = checkpoint;
        return super.snapshotState(checkpoint, timestamp, options, factory);
    }
}
