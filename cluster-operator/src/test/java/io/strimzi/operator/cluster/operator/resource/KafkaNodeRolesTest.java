/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.strimzi.operator.cluster.model.NodeRef;
import io.strimzi.operator.common.model.Labels;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;

public class KafkaNodeRolesTest {
    private static final NodeRef COMBINED = new NodeRef("c-combined-0", 0, "combined", true, true);
    private static final NodeRef BROKER = new NodeRef("c-brokers-0", 0, "brokers", false, true);

    @Test
    public void testRolesAreTakenFromPodLabels() {
        Pod pod = pod(Map.of(Labels.STRIMZI_CONTROLLER_ROLE_LABEL, "true", Labels.STRIMZI_BROKER_ROLE_LABEL, "false"));

        KafkaNodeRoles roles = KafkaNodeRoles.fromPod(pod, COMBINED);

        assertThat(roles.controller(), is(true));
        assertThat(roles.broker(), is(false));
        assertThat(roles.isControllerOnly(), is(true));
    }

    @Test
    public void testRolesFallBackToNodeRefWhenLabelsAreMissing() {
        KafkaNodeRoles roles = KafkaNodeRoles.fromPod(pod(Map.of()), COMBINED);

        assertThat(roles.controller(), is(true));
        assertThat(roles.broker(), is(true));
        assertThat(roles.isControllerOnly(), is(false));
    }

    @Test
    public void testOnlyMissingLabelFallsBackToNodeRef() {
        Pod pod = pod(Map.of(Labels.STRIMZI_BROKER_ROLE_LABEL, "false"));

        KafkaNodeRoles roles = KafkaNodeRoles.fromPod(pod, COMBINED);

        assertThat(roles.controller(), is(true));
        assertThat(roles.broker(), is(false));
    }

    @Test
    public void testBrokerIsNotControllerOnly() {
        KafkaNodeRoles roles = KafkaNodeRoles.fromPod(pod(Map.of()), BROKER);

        assertThat(roles.controller(), is(false));
        assertThat(roles.broker(), is(true));
        assertThat(roles.isControllerOnly(), is(false));
    }

    private static Pod pod(Map<String, String> labels) {
        return new PodBuilder()
                .withNewMetadata()
                    .withName("pod")
                    .withLabels(labels)
                .endMetadata()
                .build();
    }
}
