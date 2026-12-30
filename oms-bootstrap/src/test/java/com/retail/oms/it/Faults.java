package com.retail.oms.it;

import org.testcontainers.containers.ContainerState;

/** Freezes a container, so that its peers see silence rather than a refused connection, and always thaws it. */
final class Faults {

    interface Action {
        void run() throws Exception;
    }

    static void whileFrozen(ContainerState container, Action action) throws Exception {
        var docker = container.getDockerClient();
        docker.pauseContainerCmd(container.getContainerId()).exec();
        try {
            action.run();
        } finally {
            docker.unpauseContainerCmd(container.getContainerId()).exec();
        }
    }

    private Faults() {
    }
}
