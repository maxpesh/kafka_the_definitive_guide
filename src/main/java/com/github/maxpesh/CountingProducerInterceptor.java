package com.github.maxpesh;

import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class CountingProducerInterceptor implements ProducerInterceptor<String, String> {
    private final AtomicLong numSend = new AtomicLong(0);
    private final AtomicLong numAcked = new AtomicLong(0);
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> producerRecord) {
        numSend.incrementAndGet();
        return producerRecord;
    }

    @Override
    public void onAcknowledgement(RecordMetadata recordMetadata, Exception e) {
        numAcked.incrementAndGet();
    }

    @Override
    public void close() {
        executor.shutdown();
    }

    @Override
    public void configure(Map<String, ?> map) {
        var windowSize = (long) map.get("counting.interceptor.window.size.ms");
        executor.scheduleAtFixedRate(this::run, windowSize, windowSize, TimeUnit.MILLISECONDS);
    }

    private void run() {
        System.out.println("numSend = " + numSend.getAndSet(0));
        System.out.println("numAcked = " + numAcked.getAndSet(0));
    }
}
