package com.example.orderstream.kafka;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class SimulationControllerTest {

    private final FailureSimulator simulator = new FailureSimulator(true, "payment-service");
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new SimulationController(simulator, null, null)).build();

    @Test
    void permanentRuleNeedsNoFailureCount() throws Exception {
        mvc.perform(put("/simulations/failures/ORD-1").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"PERMANENT\"}"))
                .andExpect(status().isOk());

        assertThatThrownBy(() -> simulator.apply("ORD-1", "e1")).isInstanceOf(PermanentEventException.class);

        mvc.perform(delete("/simulations/failures/ORD-1")).andExpect(status().isNoContent());
        simulator.apply("ORD-1", "e2");
    }

    @Test
    void transientRuleFailsTheGivenNumberOfAttempts() throws Exception {
        mvc.perform(put("/simulations/failures/ORD-2").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"TRANSIENT\",\"failures\":1}"))
                .andExpect(status().isOk());

        assertThatThrownBy(() -> simulator.apply("ORD-2", "e1")).isInstanceOf(TransientEventException.class);
        simulator.apply("ORD-2", "e1");
        assertThat(simulator.attempts("e1")).isEqualTo(2);
    }

    @Test
    void transientRuleWithoutFailuresIsRejected() throws Exception {
        mvc.perform(put("/simulations/failures/ORD-3").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"TRANSIENT\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void directivesOnlyApplyToTheirService() {
        assertThatThrownBy(() -> simulator.apply("FAIL-PAYMENT-PERMANENT-1", "e1"))
                .isInstanceOf(PermanentEventException.class);
        simulator.apply("FAIL-INVENTORY-PERMANENT-1", "e2");
    }
}
