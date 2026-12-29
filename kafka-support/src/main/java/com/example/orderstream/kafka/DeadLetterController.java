package com.example.orderstream.kafka;

import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Operator endpoints for this service's dead letters:
 * <ul>
 *   <li>{@code GET /dlt}: DLT of each consumed topic, with total and pending counts</li>
 *   <li>{@code GET /dlt/{sourceTopic}}: the dead letters, with failure metadata</li>
 *   <li>{@code POST /dlt/{sourceTopic}/replay[?partition=&offset=]}: replay pending
 *       dead letters, or one</li>
 * </ul>
 */
@RestController
@RequestMapping("/dlt")
public class DeadLetterController {

    public record DeadLetterTopicSummary(String sourceTopic, String dltTopic, long total, long pending) {
    }

    private final DeadLetterReplayService replayService;
    private final KafkaListenerEndpointRegistry listenerRegistry;

    public DeadLetterController(DeadLetterReplayService replayService,
                                KafkaListenerEndpointRegistry listenerRegistry) {
        this.replayService = replayService;
        this.listenerRegistry = listenerRegistry;
    }

    @GetMapping
    public List<DeadLetterTopicSummary> summary() {
        return listenerRegistry.getListenerContainers().stream()
                .map(container -> container.getContainerProperties().getTopics())
                .filter(Objects::nonNull)
                .flatMap(Arrays::stream)
                .distinct()
                .sorted()
                .map(topic -> {
                    var counts = DeadLetterReplayService.countByReplayed(replayService.list(topic));
                    long pending = counts.get(false);
                    return new DeadLetterTopicSummary(topic, DeadLetterTopics.of(topic),
                            pending + counts.get(true), pending);
                })
                .toList();
    }

    @GetMapping("/{sourceTopic}")
    public List<DeadLetterReplayService.DeadLetter> list(@PathVariable String sourceTopic) {
        return replayService.list(sourceTopic);
    }

    @PostMapping("/{sourceTopic}/replay")
    public List<DeadLetterReplayService.ReplayResult> replay(@PathVariable String sourceTopic,
                                                             @RequestParam(required = false) Integer partition,
                                                             @RequestParam(required = false) Long offset) {
        return replayService.replay(sourceTopic, partition, offset);
    }
}
