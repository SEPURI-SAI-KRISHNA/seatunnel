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

import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.StateSnapshotContextSynchronousImpl;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializer;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

/**
 * Lets a streaming committer operator of Flink 1.13 commit everything it holds when its input ends.
 *
 * <p>Flink 1.13 takes no checkpoint once a task has finished, so a commit that waits for the next
 * checkpoint would never run. Flink's own batch committers commit at this point too.
 */
class EndOfInputCommitOperator<InputT, OutputT>
        implements OneInputStreamOperator<InputT, OutputT>, BoundedOneInput {

    private final AbstractStreamOperator<OutputT> delegate;
    private final OneInputStreamOperator<InputT, OutputT> input;
    private long stopSavepointId = -1;
    private boolean stoppedWithSavepoint;

    /** @param delegate one of Flink's streaming committer operators, already set up */
    @SuppressWarnings("unchecked")
    EndOfInputCommitOperator(AbstractStreamOperator<OutputT> delegate) {
        this.delegate = delegate;
        this.input = (OneInputStreamOperator<InputT, OutputT>) delegate;
    }

    @Override
    public void endInput() throws Exception {
        if (delegate instanceof BoundedOneInput) {
            ((BoundedOneInput) delegate).endInput();
        }
        if (stoppedWithSavepoint) {
            // What arrived after the savepoint is read again by the job that resumes from it.
            return;
        }
        // The delegate only commits what it has snapshotted, in the order of the checkpoint ids.
        delegate.snapshotState(
                new StateSnapshotContextSynchronousImpl(Long.MAX_VALUE, Long.MAX_VALUE));
        delegate.notifyCheckpointComplete(Long.MAX_VALUE);
    }

    @Override
    public void processElement(StreamRecord<InputT> element) throws Exception {
        input.processElement(element);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        input.processWatermark(mark);
    }

    @Override
    public void processLatencyMarker(LatencyMarker latencyMarker) throws Exception {
        input.processLatencyMarker(latencyMarker);
    }

    @Override
    public void open() throws Exception {
        delegate.open();
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }

    @Override
    public void dispose() throws Exception {
        delegate.dispose();
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        delegate.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public OperatorSnapshotFutures snapshotState(
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            CheckpointStreamFactory storageLocation)
            throws Exception {
        if (checkpointOptions.getCheckpointType().isSynchronous()) {
            stopSavepointId = checkpointId;
        }
        return delegate.snapshotState(checkpointId, timestamp, checkpointOptions, storageLocation);
    }

    @Override
    public void initializeState(StreamTaskStateInitializer streamTaskStateManager)
            throws Exception {
        delegate.initializeState(streamTaskStateManager);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        delegate.notifyCheckpointComplete(checkpointId);
        if (checkpointId == stopSavepointId) {
            stoppedWithSavepoint = true;
        }
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        delegate.notifyCheckpointAborted(checkpointId);
    }

    @Override
    public void setKeyContextElement1(StreamRecord<?> record) throws Exception {
        delegate.setKeyContextElement1(record);
    }

    @Override
    public void setKeyContextElement2(StreamRecord<?> record) throws Exception {
        delegate.setKeyContextElement2(record);
    }

    @Override
    public void setCurrentKey(Object key) {
        delegate.setCurrentKey(key);
    }

    @Override
    public Object getCurrentKey() {
        return delegate.getCurrentKey();
    }

    @Override
    public MetricGroup getMetricGroup() {
        return delegate.getMetricGroup();
    }

    @Override
    public OperatorID getOperatorID() {
        return delegate.getOperatorID();
    }
}
