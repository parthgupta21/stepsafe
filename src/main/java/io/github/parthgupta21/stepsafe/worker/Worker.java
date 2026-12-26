package io.github.parthgupta21.stepsafe.worker;

import io.github.parthgupta21.stepsafe.engine.Run;
import io.github.parthgupta21.stepsafe.engine.RunExecutor;
import io.github.parthgupta21.stepsafe.engine.RunRepository;
import io.github.parthgupta21.stepsafe.engine.WorkflowRegistry;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("worker")
class Worker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);
    private static final int CLEANUP_BATCH = 1000;

    private final String id = hostName() + "-" + UUID.randomUUID();
    private final Map<UUID, Long> ownedTokens = new ConcurrentHashMap<>();
    private final RunRepository runs;
    private final RunExecutor executor;
    private final WorkflowRegistry registry;
    private final WorkerProperties properties;
    private final Semaphore freeThreads;
    private ExecutorService threads;
    private ScheduledExecutorService poller;
    private ScheduledExecutorService leaseRenewer;
    private ScheduledExecutorService cleaner;
    private volatile boolean running;

    Worker(RunRepository runs, RunExecutor executor, WorkflowRegistry registry, WorkerProperties properties) {
        this.runs = runs;
        this.executor = executor;
        this.registry = registry;
        this.properties = properties;
        this.freeThreads = new Semaphore(properties.threads());
    }

    @Override
    public void start() {
        threads = Executors.newFixedThreadPool(properties.threads());
        poller = Executors.newSingleThreadScheduledExecutor();
        leaseRenewer = Executors.newSingleThreadScheduledExecutor();
        cleaner = Executors.newSingleThreadScheduledExecutor();
        running = true;
        repeat(poller, properties.poll(), this::claimRuns);
        repeat(leaseRenewer, properties.lease().dividedBy(3), this::renewLeases);
        repeat(cleaner, Duration.ofHours(1), this::deleteOldRuns);
    }

    @Override
    public void stop() {
        running = false;
        cleaner.shutdownNow();
        poller.shutdown();
        try {
            poller.awaitTermination(5, TimeUnit.SECONDS);
            threads.shutdown();
            threads.awaitTermination(properties.shutdownWait().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        leaseRenewer.shutdown();
        ownedTokens.forEach(runs::release);
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private synchronized void claimRuns() {
        int free = freeThreads.drainPermits();
        List<Run> claimed = List.of();
        try {
            if (running && free > 0) {
                claimed = runs.claim(id, properties.lease(), free, registry);
            }
        } finally {
            freeThreads.release(free - claimed.size());
        }
        for (Run run : claimed) {
            ownedTokens.put(run.id(), run.leaseToken());
            threads.execute(() -> execute(run));
        }
    }

    private void execute(Run run) {
        try {
            executor.execute(run);
        } finally {
            ownedTokens.remove(run.id(), run.leaseToken());
            freeThreads.release();
            if (running) {
                poller.execute(this::claimRuns);
            }
        }
    }

    private void deleteOldRuns() {
        while (running && runs.deleteFinishedBefore(properties.retention(), CLEANUP_BATCH) == CLEANUP_BATCH) {
            log.info("Deleted {} old runs", CLEANUP_BATCH);
        }
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }

    private void renewLeases() {
        if (!ownedTokens.isEmpty()) {
            runs.renewLeases(Map.copyOf(ownedTokens), properties.lease());
        }
    }

    private void repeat(ScheduledExecutorService scheduler, Duration interval, Runnable task) {
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                task.run();
            } catch (Throwable e) {
                log.warn("Worker task failed, will try again", e);
            }
        }, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }
}
