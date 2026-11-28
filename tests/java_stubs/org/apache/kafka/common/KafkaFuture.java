package org.apache.kafka.common; public abstract class KafkaFuture<T>{ public abstract T get() throws InterruptedException, java.util.concurrent.ExecutionException; }
