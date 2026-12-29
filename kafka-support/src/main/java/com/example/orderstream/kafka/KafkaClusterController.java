package com.example.orderstream.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * {@code GET /kafka/cluster}: a read-only view of the brokers, the active
 * controller, the application topics with partition leaders, replicas, ISR and
 * offsets, and the consumer groups with committed offsets and lag. End offsets
 * are read with {@code read_committed} isolation, the same as the services'
 * consumers, so lag counts only committed records still to be read
 * (transaction markers can leave a lag of 1 on an idle partition).
 */
@RestController
public class KafkaClusterController implements DisposableBean {

    public record Cluster(String clusterId, Integer controllerId, List<Broker> brokers, List<Topic> topics,
                          List<Group> groups) {
    }

    public record Broker(int id, String host, Integer port, String rack, boolean online,
                         int leaderPartitions, int replicaPartitions) {
    }

    public record Topic(String name, int replicationFactor, Integer minInsyncReplicas, List<Partition> partitions) {
    }

    public record Partition(int partition, Integer leader, List<Integer> replicas, List<Integer> isr,
                            Long startOffset, Long endOffset) {
    }

    public record Group(String groupId, String state, int members, Long lag, List<GroupPartition> partitions) {
    }

    public record GroupPartition(String topic, int partition, Long committedOffset, Long endOffset, Long lag,
                                 String clientId, String host) {
    }

    private static final long TIMEOUT_SECONDS = 10;

    private final KafkaAdmin kafkaAdmin;
    private Admin admin;

    public KafkaClusterController(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    @GetMapping("/kafka/cluster")
    public Cluster cluster() throws Exception {
        Admin admin = admin();

        DescribeClusterResult described = admin.describeCluster();
        Collection<Node> liveNodes = get(described.nodes());
        String clusterId = get(described.clusterId());
        Integer controllerId = activeController(admin);

        Set<String> names = get(admin.listTopics(new ListTopicsOptions().listInternal(false)).names());
        List<TopicDescription> descriptions = get(admin.describeTopics(names).allTopicNames()).values().stream()
                .sorted(Comparator.comparing(TopicDescription::name))
                .toList();
        Map<String, Integer> minIsr = minInsyncReplicas(admin, names);

        List<TopicPartition> partitions = descriptions.stream()
                .flatMap(topic -> topic.partitions().stream()
                        .map(info -> new TopicPartition(topic.name(), info.partition())))
                .toList();
        Map<TopicPartition, Long> startOffsets = offsets(admin, partitions, OffsetSpec.earliest());
        Map<TopicPartition, Long> endOffsets = offsets(admin, partitions, OffsetSpec.latest());

        List<Topic> topics = descriptions.stream()
                .map(topic -> new Topic(topic.name(),
                        topic.partitions().isEmpty() ? 0 : topic.partitions().get(0).replicas().size(),
                        minIsr.get(topic.name()),
                        topic.partitions().stream()
                                .map(info -> {
                                    TopicPartition tp = new TopicPartition(topic.name(), info.partition());
                                    return new Partition(info.partition(), leaderId(info), ids(info.replicas()),
                                            ids(info.isr()), startOffsets.get(tp), endOffsets.get(tp));
                                })
                                .toList()))
                .toList();

        return new Cluster(clusterId, controllerId, brokers(liveNodes, topics), topics,
                groups(admin, endOffsets));
    }

    private List<Broker> brokers(Collection<Node> liveNodes, List<Topic> topics) {
        Map<Integer, Node> live = liveNodes.stream().collect(Collectors.toMap(Node::id, Function.identity()));
        Set<Integer> ids = new TreeSet<>(live.keySet());
        topics.forEach(topic -> topic.partitions().forEach(partition -> ids.addAll(partition.replicas())));
        return ids.stream()
                .map(id -> {
                    Node node = live.get(id);
                    int leaders = 0;
                    int replicas = 0;
                    for (Topic topic : topics) {
                        for (Partition partition : topic.partitions()) {
                            leaders += id.equals(partition.leader()) ? 1 : 0;
                            replicas += partition.replicas().contains(id) ? 1 : 0;
                        }
                    }
                    return new Broker(id, node == null ? null : node.host(), node == null ? null : node.port(),
                            node == null ? null : node.rack(), node != null, leaders, replicas);
                })
                .toList();
    }

    private List<Group> groups(Admin admin, Map<TopicPartition, Long> endOffsets) throws Exception {
        List<String> groupIds = get(admin.listGroups(ListGroupsOptions.forConsumerGroups()).valid()).stream()
                .map(GroupListing::groupId)
                .sorted()
                .toList();
        if (groupIds.isEmpty()) {
            return List.of();
        }
        Map<String, ConsumerGroupDescription> descriptions = get(admin.describeConsumerGroups(groupIds).all());
        Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = get(admin.listConsumerGroupOffsets(
                groupIds.stream().collect(Collectors.toMap(id -> id, id -> new ListConsumerGroupOffsetsSpec())))
                .all());

        List<Group> groups = new ArrayList<>();
        for (String groupId : groupIds) {
            ConsumerGroupDescription description = descriptions.get(groupId);
            Map<TopicPartition, MemberDescription> owners = new HashMap<>();
            description.members().forEach(member ->
                    member.assignment().topicPartitions().forEach(tp -> owners.put(tp, member)));
            Map<TopicPartition, OffsetAndMetadata> offsets = committed.getOrDefault(groupId, Map.of());

            Set<TopicPartition> all = new TreeSet<>(Comparator.comparing(TopicPartition::topic)
                    .thenComparingInt(TopicPartition::partition));
            all.addAll(owners.keySet());
            offsets.forEach((tp, offset) -> {
                if (offset != null) {
                    all.add(tp);
                }
            });

            long totalLag = 0;
            boolean lagKnown = false;
            List<GroupPartition> partitions = new ArrayList<>();
            for (TopicPartition tp : all) {
                OffsetAndMetadata offset = offsets.get(tp);
                Long committedOffset = offset == null ? null : offset.offset();
                Long end = endOffsets.get(tp);
                Long lag = committedOffset == null || end == null ? null : Math.max(0, end - committedOffset);
                if (lag != null) {
                    totalLag += lag;
                    lagKnown = true;
                }
                MemberDescription owner = owners.get(tp);
                partitions.add(new GroupPartition(tp.topic(), tp.partition(), committedOffset, end, lag,
                        owner == null ? null : owner.clientId(), owner == null ? null : owner.host()));
            }
            groups.add(new Group(groupId, description.groupState().toString(), description.members().size(),
                    lagKnown ? totalLag : null, partitions));
        }
        return groups;
    }

    private static Integer activeController(Admin admin) {
        try {
            return get(admin.describeMetadataQuorum().quorumInfo()).leaderId();
        } catch (Exception ex) {
            return null;
        }
    }

    private static Map<String, Integer> minInsyncReplicas(Admin admin, Set<String> topics) {
        try {
            Map<ConfigResource, Config> configs = get(admin.describeConfigs(topics.stream()
                    .map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic))
                    .toList()).all());
            Map<String, Integer> result = new HashMap<>();
            configs.forEach((resource, config) -> {
                var entry = config.get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG);
                if (entry != null && entry.value() != null) {
                    result.put(resource.name(), Integer.parseInt(entry.value()));
                }
            });
            return result;
        } catch (Exception ex) {
            return Map.of();
        }
    }

    /** Offsets per partition; a partition without a leader is left out rather than failing the view. */
    private static Map<TopicPartition, Long> offsets(Admin admin, List<TopicPartition> partitions, OffsetSpec spec) {
        ListOffsetsResult result = admin.listOffsets(
                partitions.stream().collect(Collectors.toMap(tp -> tp, tp -> spec)),
                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED));
        Map<TopicPartition, Long> offsets = new HashMap<>();
        for (TopicPartition tp : partitions) {
            try {
                offsets.put(tp, get(result.partitionResult(tp)).offset());
            } catch (Exception ex) {
                // leader unavailable: offset unknown
            }
        }
        return offsets;
    }

    private static Integer leaderId(TopicPartitionInfo info) {
        Node leader = info.leader();
        return leader == null || leader.id() < 0 ? null : leader.id();
    }

    private static List<Integer> ids(List<Node> nodes) {
        return nodes.stream().map(Node::id).toList();
    }

    private static <T> T get(KafkaFuture<T> future) throws Exception {
        try {
            return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException ex) {
            throw ex.getCause() instanceof Exception cause ? cause : ex;
        }
    }

    private synchronized Admin admin() {
        if (admin == null) {
            admin = Admin.create(kafkaAdmin.getConfigurationProperties());
        }
        return admin;
    }

    @ExceptionHandler({TimeoutException.class, org.apache.kafka.common.KafkaException.class})
    public ResponseEntity<String> unavailable(Exception ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body("Kafka unavailable: " + ex.getMessage());
    }

    @Override
    public synchronized void destroy() {
        if (admin != null) {
            admin.close();
        }
    }
}
