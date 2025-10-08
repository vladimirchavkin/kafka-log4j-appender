package ru.chavkin.em.appender;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.Core;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;

import java.util.Properties;

@Plugin(
        name = "Kafka",
        category = Core.CATEGORY_NAME,
        elementType = Appender.ELEMENT_TYPE,
        printObject = true
)
public class KafkaAppender extends AbstractAppender {

    private KafkaProducer<String, String> producer;
    private String topic;

    protected KafkaAppender(String name, String bootstrapServers, String topic) {
        super(name, null, null, false, null);
        this.topic = topic;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void append(LogEvent event) {
        String message = event.getMessage().getFormattedMessage();
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, message);
        producer.send(record, (metadata, exception) -> {
            System.err.println("Failed to send log message to Kafka: " + exception.getMessage());
        });
    }

    @Override
    public void stop() {
        producer.close();
        super.stop();
    }

    @PluginFactory
    public static KafkaAppender createAppender(
            @PluginAttribute("name") String name,
            @PluginAttribute("bootstrapServers") String bootstrapServers,
            @PluginAttribute("topic") String topic) {
        if (name == null || bootstrapServers == null || topic == null) {
            throw  new IllegalArgumentException("Either name or bootstrapServers or topic is required.");
        }
        return new  KafkaAppender(name, bootstrapServers, topic);
    }
}
