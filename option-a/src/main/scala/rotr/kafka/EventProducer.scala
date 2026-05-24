package rotr.kafka

import akka.actor.typed.ActorSystem
import akka.kafka.ProducerSettings
import akka.kafka.scaladsl.Producer
import akka.stream.scaladsl.Source
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import io.confluent.kafka.serializers.KafkaAvroSerializer
import org.apache.avro.generic.GenericRecord

import scala.concurrent.Future

object EventProducer {
  
  private var producer: akka.kafka.scaladsl.Producer.type = _
  private var settings: ProducerSettings[String, GenericRecord] = _
  
  def init(schemaRegistryUrl: String, bootstrapServers: String)(implicit system: ActorSystem[_]): Unit = {
    val serializer = new KafkaAvroSerializer()
    serializer.configure(
      java.util.Map.of(
        "schema.registry.url", schemaRegistryUrl,
        "value.subject.name.strategy", "io.confluent.kafka.serializers.subject.TopicRecordNameStrategy"
      ),
      false
    )

    settings = ProducerSettings(system, new StringSerializer, serializer.asInstanceOf[org.apache.kafka.common.serialization.Serializer[GenericRecord]])
      .withBootstrapServers(bootstrapServers)
      .withProperty(org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
      .withProperty(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG, "all")
  }

  def publish(topic: String, key: String, record: GenericRecord)(implicit system: ActorSystem[_]): Unit = {
    if (settings != null) {
      Source.single(new ProducerRecord[String, GenericRecord](topic, key, record))
        .runWith(Producer.plainSink(settings))
    } else {
      system.log.error("EventProducer not initialized!")
    }
  }
}
