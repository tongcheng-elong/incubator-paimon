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

package org.apache.paimon.operation;

import org.apache.paimon.TestFileStore;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.TestMetricRegistry;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.table.ExpireSnapshotsImpl;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for {@link CommitMetrics#SNAPSHOT_GAP}. */
public class FileStoreCommitSnapshotGapMetricsTest extends FileStoreCommitTestBase {

    @SuppressWarnings("unchecked")
    @Test
    public void testSnapshotGapGaugeUpdatesAndFallback() {
        CommitMetrics metrics =
                new CommitMetrics(
                        new TestMetricRegistry(), Identifier.create("myDatabase", "myTable"));
        Gauge<Long> snapshotGap =
                (Gauge<Long>) metrics.getMetricGroup().getMetrics().get(CommitMetrics.SNAPSHOT_GAP);

        assertThat(snapshotGap).isNotNull();
        assertThat(snapshotGap.getValue()).isEqualTo(0L);

        metrics.reportSnapshotGap(5L);
        assertThat(snapshotGap.getValue()).isEqualTo(5L);

        SnapshotManager failingManager = mock(SnapshotManager.class);
        when(failingManager.earliestSnapshotId()).thenThrow(new RuntimeException("boom"));
        metrics.reportSnapshotGap(failingManager);
        assertThat(snapshotGap.getValue()).isEqualTo(0L);
    }

    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSnapshotGapMetricOnCommitAndOverwrite(boolean overwrite) throws Exception {
        TestFileStore store = createStore(false);
        CommitMetrics metrics =
                new CommitMetrics(
                        new TestMetricRegistry(), Identifier.create("myDatabase", "myTable"));
        Gauge<Long> snapshotGap =
                (Gauge<Long>) metrics.getMetricGroup().getMetrics().get(CommitMetrics.SNAPSHOT_GAP);

        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.withMetrics(metrics);
            assertThat(snapshotGap.getValue()).isEqualTo(0L);

            commit.ignoreEmptyCommit(true);
            assertThat(commit.commit(new ManifestCommittable(0), false)).isZero();
            assertThat(snapshotGap.getValue()).isEqualTo(0L);

            commit.ignoreEmptyCommit(false);
            for (long i = 0; i < 3; i++) {
                ManifestCommittable committable = new ManifestCommittable(i + 1);
                assertThat(
                                overwrite
                                        ? commit.overwritePartition(
                                                Collections.emptyMap(), committable)
                                        : commit.commit(committable, false))
                        .isEqualTo(1);
                assertThat(snapshotGap.getValue()).isEqualTo(i);
            }

            ((ExpireSnapshotsImpl) store.newExpire(1, 1, Long.MAX_VALUE)).expireUntil(1, 2);

            ManifestCommittable committable = new ManifestCommittable(4);
            assertThat(
                            overwrite
                                    ? commit.overwritePartition(Collections.emptyMap(), committable)
                                    : commit.commit(committable, false))
                    .isEqualTo(1);
            assertThat(snapshotGap.getValue()).isEqualTo(2L);
        }
    }
}
