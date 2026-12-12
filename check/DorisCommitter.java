package org.apache.seatunnel.connectors.doris.sink.committer;

import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;

import org.apache.http.impl.client.CloseableHttpClient;

import java.util.Collections;
import java.util.List;

/**
 * Check only (#13775 Doris upgrade check), never committed to SeaTunnel. Replaces the committer in a
 * copy of the 3.1.0 Doris jar: it leaves every pre-committed transaction open, as if the job died
 * between the savepoint and the commit. The writer and state classes of 3.1.0 stay untouched.
 */
public class DorisCommitter implements SinkCommitter<DorisCommitInfo> {

    public DorisCommitter(DorisSinkConfig dorisSinkConfig) {}

    public DorisCommitter(DorisSinkConfig dorisSinkConfig, CloseableHttpClient client) {}

    DorisCommitter(
            DorisSinkConfig dorisSinkConfig,
            CloseableHttpClient client,
            RetrySleeper retrySleeper) {}

    @Override
    public List<DorisCommitInfo> commit(List<DorisCommitInfo> commitInfos) {
        for (DorisCommitInfo info : commitInfos) {
            System.out.println(
                    "NOCOMMIT left open txn " + info.getTxbID() + " label " + info.getLabel());
        }
        return Collections.emptyList();
    }

    @Override
    public void abort(List<DorisCommitInfo> commitInfos) {
        for (DorisCommitInfo info : commitInfos) {
            System.out.println("NOCOMMIT abort ignored for txn " + info.getTxbID());
        }
    }

    @FunctionalInterface
    interface RetrySleeper {
        void sleep(int retry) throws java.io.IOException;
    }
}
