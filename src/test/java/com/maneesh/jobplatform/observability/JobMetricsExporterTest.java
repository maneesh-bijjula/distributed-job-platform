package com.maneesh.jobplatform.observability;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.management.ManagementFactory;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.dao.DataAccessResourceFailureException;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

class JobMetricsExporterTest {
    @ParameterizedTest
    @ValueSource(booleans={false,true})
    void overlappingRefreshesCannotPublishOlderTotalsOrHealthAfterANewerRefresh(boolean olderReadFails) throws Exception {
        var repository=mock(MetricsSnapshotRepository.class);
        var rabbit=mock(RabbitTemplate.class);
        when(rabbit.getConnectionFactory()).thenReturn(mock(ConnectionFactory.class));
        var operations=mock(OperationMetrics.class);
        var registry=new SimpleMeterRegistry();
        try {
            var exporter=new JobMetricsExporter(repository,rabbit,operations,registry);
            var olderReadCaptured=new CountDownLatch(1);
            var releaseOlderRead=new CountDownLatch(1);
            var newerCallerStarted=new CountDownLatch(1);
            var reads=new AtomicInteger();
            when(repository.load()).thenAnswer(call->{
                int read=reads.incrementAndGet();
                if(read==1) {
                    olderReadCaptured.countDown();
                    if(!releaseOlderRead.await(10,TimeUnit.SECONDS)) throw new AssertionError("Older snapshot was not released");
                    if(olderReadFails) throw new DataAccessResourceFailureException("Older read failed");
                    return snapshot(1);
                }
                return snapshot(2);
            });
            var olderTask=new FutureTask<Void>(()->{ exporter.refresh(); return null; });
            var newerTask=new FutureTask<Void>(()->{
                newerCallerStarted.countDown(); exporter.refresh(); return null;
            });
            Thread older=Thread.ofPlatform().name("older-metrics-refresh").unstarted(olderTask);
            Thread newer=Thread.ofPlatform().name("newer-metrics-refresh").unstarted(newerTask);
            older.start();
            try {
                assertThat(olderReadCaptured.await(5,TimeUnit.SECONDS)).isTrue();
                newer.start();
                assertThat(newerCallerStarted.await(5,TimeUnit.SECONDS)).isTrue();
                // Force the stale completion when overlap is possible. With serialized refreshes,
                // observe the newer caller waiting on this exporter before releasing the old read.
                // No sleep or speed-based assertion chooses which refresh finishes first.
                await().atMost(5,TimeUnit.SECONDS).until(()->
                        newerTask.isDone() || waitingForExporter(newer,older,exporter));
            } finally {
                releaseOlderRead.countDown();
                olderTask.get(5,TimeUnit.SECONDS);
                if(newer.getState()!=Thread.State.NEW) newerTask.get(5,TimeUnit.SECONDS);
            }
            assertThat(reads.get()).isEqualTo(2);
            assertThat(registry.get("job.platform.jobs.accepted").tag("type","UPPERCASE").functionCounter().count()).isEqualTo(2);
            assertThat(registry.get("job.platform.snapshot.up").gauge().value()).isEqualTo(1);

            // A subsequent storage outage must retain that newest successful value.
            doThrow(new DataAccessResourceFailureException("Storage unavailable")).when(repository).load();
            exporter.refresh();
            assertThat(registry.get("job.platform.jobs.accepted").tag("type","UPPERCASE").functionCounter().count()).isEqualTo(2);
            assertThat(registry.get("job.platform.snapshot.up").gauge().value()).isZero();
            verify(operations,times(olderReadFails?2:1)).failed(OperationMetrics.Operation.SNAPSHOT_REFRESH);
        } finally { registry.close(); }
    }

    private static boolean waitingForExporter(Thread newer,Thread older,JobMetricsExporter exporter) {
        var info=ManagementFactory.getThreadMXBean().getThreadInfo(newer.threadId());
        return info!=null && info.getThreadState()==Thread.State.BLOCKED && info.getLockInfo()!=null
                && info.getLockOwnerId()==older.threadId()
                && info.getLockInfo().getIdentityHashCode()==System.identityHashCode(exporter);
    }

    private static MetricsSnapshotRepository.Snapshot snapshot(double accepted) {
        return new MetricsSnapshotRepository.Snapshot(Map.of("event:SUBMITTED:UPPERCASE",accepted),Map.of());
    }
}
