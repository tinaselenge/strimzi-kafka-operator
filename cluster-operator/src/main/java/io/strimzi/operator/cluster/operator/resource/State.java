/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource;

/**
 * State of a Kafka node, as observed by the {@link KafkaRoller} at the start of an attempt to roll or reconfigure it.
 */
enum State {
    /**
     * The state has not been observed yet, for example because the pod does not exist.
     */
    UNKNOWN,

    /**
     * The pod is stuck or unschedulable, so it will not become ready without a restart.
     */
    NOT_RUNNING,

    /**
     * The pod is running, but it did not become ready in time and the Kafka node is not performing log recovery.
     */
    NOT_READY,

    /**
     * The pod is not ready because the Kafka node is performing log recovery.
     */
    RECOVERING,

    /**
     * The pod is ready.
     */
    READY
}
