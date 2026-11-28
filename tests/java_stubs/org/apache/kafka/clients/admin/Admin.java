package org.apache.kafka.clients.admin; import java.util.*; import org.apache.kafka.common.KafkaFuture;
public interface Admin extends AutoCloseable { static Admin create(Map<String,Object> m){return null;}
 ListTopicsResult listTopics(); DeleteTopicsResult deleteTopics(Collection<String> t); CreateTopicsResult createTopics(Collection<NewTopic> t);
 DescribeTopicsResult describeTopics(Collection<String> t); void close(); }
