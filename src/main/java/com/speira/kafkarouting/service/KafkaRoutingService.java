package com.speira.kafkarouting.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaRoutingService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaRoutingService.class);
    private final Set<String> existingTopics = ConcurrentHashMap.newKeySet();

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private AdminClient adminClient;

    @KafkaListener(topics = "${app.kafka.source-topic}")
    public void listen(ConsumerRecord<String, String> record) {
        String key = record.key();
        String value = record.value();
        
        if (key == null || key.isEmpty()) {
            logger.warn("Nachricht ohne Key empfangen - wird ignoriert: {}", value);
            return;
        }

        logger.info("Nachricht empfangen - Key: {}, Value: {}", key, value);
        
        // KRITISCH: Asynchrone Verarbeitung verhindert Consumer-Blockierung
        CompletableFuture.runAsync(() -> {
            try {
                // Quick check: Topic bekannt?
                if (!existingTopics.contains(key)) {
                    ensureTopicExists(key);
                }
                
                // Option 1: Mit ListenableFuture und Callback
               // sendMessageWithCallback(key, value);
                
                // Option 2: Synchroner Send (einfacher, aber blockierend)
                // sendMessageSync(key, value);
                sendMessageFireAndForget(key, value);
            } catch (Exception e) {
                logger.error("Unerwarteter Fehler bei Nachrichtenverarbeitung - Key: {}, Error: {}", key, e.getMessage());
            }
        });
        
        // Consumer-Thread wird SOFORT freigegeben!
        logger.debug("Consumer-Thread freigegeben für Key: {}", key);
    }
    
    // Option 1: Asynchroner Send mit Callback
    private void sendMessageWithCallback(String key, String value) {
        ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(key, value);
        
        future.addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
            @Override
            public void onSuccess(SendResult<String, String> result) {
                logger.info("Nachricht erfolgreich gesendet - Key: {}, Offset: {}", 
                    key, result.getRecordMetadata().offset());
            }

            @Override
            public void onFailure(Throwable ex) {
                logger.error("Fehler beim Senden - Key: {}, Error: {}", key, ex.getMessage());
            }
        });
    }
    
    // Option 2: Synchroner Send (einfacher)
    private void sendMessageSync(String key, String value) {
        try {
            SendResult<String, String> result = kafkaTemplate.send(key, value).get(5, TimeUnit.SECONDS);
            logger.info("Nachricht erfolgreich gesendet - Key: {}, Offset: {}", 
                key, result.getRecordMetadata().offset());
        } catch (Exception e) {
            logger.error("Fehler beim Senden - Key: {}, Error: {}", key, e.getMessage());
        }
    }
    
    // Option 3: Fire-and-Forget (schnellste)
    private void sendMessageFireAndForget(String key, String value) {
        try {
            kafkaTemplate.send(key, value);
            logger.info("Nachricht gesendet (fire-and-forget) - Key: {}", key);
        } catch (Exception e) {
            logger.error("Fehler beim Senden - Key: {}, Error: {}", key, e.getMessage());
        }
    }
    
    private void ensureTopicExists(String topicName) {
        try {
            // Mit Timeout um Blockierung zu verhindern
            Set<String> topics = adminClient.listTopics().names().get(3, TimeUnit.SECONDS);
            
            if (!topics.contains(topicName)) {
                logger.info("Erstelle Topic: {}", topicName);
                NewTopic newTopic = new NewTopic(topicName, 1, (short) 1);
                adminClient.createTopics(Collections.singleton(newTopic))
                    .all()
                    .get(5, TimeUnit.SECONDS); // Timeout!
                    
                logger.info("Topic {} erstellt", topicName);
            }
            
            existingTopics.add(topicName);
            
        } catch (TopicExistsException e) {
            logger.debug("Topic {} existiert bereits", topicName);
            existingTopics.add(topicName);
        } catch (Exception e) {
            logger.error("Fehler bei Topic-Erstellung {}: {}", topicName, e.getMessage());
            // Fehler nicht weiterwerfen - Consumer soll nicht blockieren
        }
    }
}