/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource;

/**
 * Action the {@link KafkaRoller} plans to take on a Kafka node.
 */
enum Action {
    /**
     * The node is up to date, so it only has to be ready.
     */
    NONE,

    /**
     * The node configuration can be updated dynamically, without a restart.
     */
    RECONFIGURE,

    /**
     * The node has to be restarted, after checking that it can be restarted without impacting availability.
     */
    RESTART,

    /**
     * The node has to be restarted without checking availability, because it is stuck or does not respond.
     */
    FORCE_RESTART
}
