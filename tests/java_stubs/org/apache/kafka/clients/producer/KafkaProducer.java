package org.apache.kafka.clients.producer; import java.util.*; import org.apache.kafka.common.*;
public class KafkaProducer<K,V> implements AutoCloseable{ public KafkaProducer(Properties p){} public Object send(ProducerRecord<K,V> r, Callback c){return null;}
 public void flush(){} public Map<MetricName, ? extends Metric> metrics(){return null;} public void close(){} }
