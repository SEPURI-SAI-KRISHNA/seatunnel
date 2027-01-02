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

import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

/** Marks the restored committables that reach the global committer. */
final class RestoredCommittableOperator<T, R>
        extends DelegatingCommitterOperator<CommittableMessage<CommitWrapper<T>>, R> {
    /** The checkpoint id of end-of-input committables. Flink's serializer makes it empty. */
    private static final long END_OF_INPUT = Long.MAX_VALUE;

    private final boolean waitsForFinalCheckpoint;
    private long pendingCheckpoint = -1;
    private boolean endInputDeferred;

    RestoredCommittableOperator(
            OneInputStreamOperator<CommittableMessage<CommitWrapper<T>>, R> delegate,
            boolean waitsForFinalCheckpoint) {
        super(delegate);
        this.waitsForFinalCheckpoint = waitsForFinalCheckpoint;
    }

    public void processElement(StreamRecord<CommittableMessage<CommitWrapper<T>>> element)
            throws Exception {
        markRecovered(element.getValue(), restoredCheckpoint);
        delegate.processElement(element);
        long checkpoint = element.getValue().getCheckpointId().orElse(END_OF_INPUT);
        if (checkpoint != END_OF_INPUT) {
            pendingCheckpoint = Math.max(pendingCheckpoint, checkpoint);
        }
    }

    static <T> void markRecovered(
            CommittableMessage<CommitWrapper<T>> message, long restoredCheckpoint) {
        if (restoredCheckpoint >= 0
                && message instanceof CommittableWithLineage
                && message.getCheckpointId().isPresent()
                && message.getCheckpointId().getAsLong() <= restoredCheckpoint) {
            ((CommittableWithLineage<CommitWrapper<T>>) message).getCommittable().markRecovered();
        }
    }

    /**
     * Flink's operator repeats its end-of-input commit until the commits of every checkpoint are
     * finished. Those of a pending checkpoint can only finish in {@link #notifyCheckpointComplete},
     * which the task cannot call before this method returns.
     */
    public void endInput() throws Exception {
        if (pendingCheckpoint >= 0) {
            if (waitsForFinalCheckpoint) {
                endInputDeferred = true;
                return;
            }
            // No checkpoint is awaited after the end of input, so nothing would commit these later.
            notifyCheckpointComplete(pendingCheckpoint);
        }
        super.endInput();
    }

    public void notifyCheckpointComplete(long checkpoint) throws Exception {
        super.notifyCheckpointComplete(checkpoint);
        if (checkpoint >= pendingCheckpoint) {
            pendingCheckpoint = -1;
            if (endInputDeferred) {
                endInputDeferred = false;
                super.endInput();
            }
        }
    }
}
