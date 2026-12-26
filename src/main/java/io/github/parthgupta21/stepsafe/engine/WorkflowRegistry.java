package io.github.parthgupta21.stepsafe.engine;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class WorkflowRegistry {

    private final List<Workflow<?, ?>> workflows;

    WorkflowRegistry(List<Workflow<?, ?>> workflows) {
        this.workflows = workflows;
        long distinct = workflows.stream().map(w -> w.name() + ":" + w.version()).distinct().count();
        if (distinct != workflows.size()) {
            throw new IllegalStateException("Two workflows share a name and version");
        }
    }

    public Optional<Workflow<?, ?>> latest(String name) {
        return workflows.stream().filter(w -> w.name().equals(name)).max(Comparator.comparingInt(Workflow::version));
    }

    Workflow<?, ?> get(String name, int version) {
        return workflows.stream()
                .filter(w -> w.name().equals(name) && w.version() == version)
                .findFirst()
                .orElseThrow();
    }

    List<Object[]> namesAndVersions() {
        return workflows.stream().map(w -> new Object[] {w.name(), w.version()}).toList();
    }
}
