/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource;

import io.fabric8.kubernetes.api.model.Pod;
import io.strimzi.operator.cluster.model.NodeRef;
import io.strimzi.operator.common.model.Labels;

/**
 * Current roles of a Kafka node.
 *
 * @param controller    Identifies if this node is a KRaft controller or not
 * @param broker        Identifies if this node is a broker or not
 */
record KafkaNodeRoles(boolean controller, boolean broker) {
    /**
     * Detects the current roles of a node from the labels of its pod. If a label is missing, we optimistically
     * assume the roles did not change and the desired roles from the node reference still apply.
     *
     * @param pod       Pod of the node
     * @param nodeRef   Reference of the node with its desired roles
     *
     * @return  Current roles of the node
     */
    static KafkaNodeRoles fromPod(Pod pod, NodeRef nodeRef) {
        return new KafkaNodeRoles(
                Labels.booleanLabel(pod, Labels.STRIMZI_CONTROLLER_ROLE_LABEL, nodeRef.controller()),
                Labels.booleanLabel(pod, Labels.STRIMZI_BROKER_ROLE_LABEL, nodeRef.broker()));
    }

    /**
     * Check if it is a controller only node
     * @return  True if the node is a KRaft controller without the broker role. False otherwise.
     */
    boolean isControllerOnly() {
        return controller && !broker;
    }

    /**
     * Check if it is a combined node meaning both controller and broker
     * @return  True if the node is both KRaft controller and broker. False otherwise.
     */
    boolean isCombined() {
        return controller && broker;
    }
}
