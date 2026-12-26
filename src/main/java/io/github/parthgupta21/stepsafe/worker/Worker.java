package io.github.parthgupta21.stepsafe.worker;

import io.github.parthgupta21.stepsafe.engine.Run;
import io.github.parthgupta21.stepsafe.engine.RunExecutor;
import io.github.parthgupta21.stepsafe.engine.RunRepository;
import io.github.parthgupta21.stepsafe.engine.WorkflowRegistry;
import jakarta.annotation.PostConstruct;
import java.util.Optional;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class Worker {

    private final RunRepository runs;
    private final RunExecutor executor;
    private final WorkflowRegistry registry;

    Worker(RunRepository runs, RunExecutor executor, WorkflowRegistry registry) {
        this.runs = runs;
        this.executor = executor;
        this.registry = registry;
    }

    @PostConstruct
    void recover() {
        runs.makeInterruptedRunsReady();
    }

    @Scheduled(fixedDelay = 500)
    void poll() {
        Optional<Run> run;
        while ((run = runs.claim(registry)).isPresent()) {
            executor.execute(run.get());
        }
    }
}
