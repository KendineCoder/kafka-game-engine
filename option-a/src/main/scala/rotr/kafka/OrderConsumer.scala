package rotr.kafka

import akka.actor.typed.ActorSystem
import akka.kafka.{ConsumerSettings, Subscriptions}
import akka.kafka.scaladsl.Consumer
import akka.stream.scaladsl.Sink
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import org.apache.avro.generic.GenericRecord

import scala.concurrent.Future

object OrderConsumer {

  def start(schemaRegistryUrl: String, bootstrapServers: String)(implicit system: ActorSystem[_]): Future[akka.Done] = {
    val deserializer = new KafkaAvroDeserializer()
    deserializer.configure(
      java.util.Collections.singletonMap("schema.registry.url", schemaRegistryUrl),
      false
    )

    val consumerSettings = ConsumerSettings(system, new StringDeserializer, deserializer.asInstanceOf[org.apache.kafka.common.serialization.Deserializer[GenericRecord]])
      .withBootstrapServers(bootstrapServers)
      .withGroupId("akka-game-engine")
      .withProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")

    Consumer
      .committableSource(consumerSettings, Subscriptions.topics("game.orders.validated"))
      .mapAsync(1) { msg =>
        val record = msg.record.value()
        // Here we would route the order to the correct ShardRegion (UnitActor, PathActor, RegionActor)
        // based on orderType.
        val orderType = record.get("orderType").toString
        val unitId = record.get("unitId").toString
        
        // Placeholder for routing logic to ShardRegions
        system.log.info(s"Consumed validated order: $orderType for unit: $unitId")
        
        Future.successful(msg.committableOffset)
      }
      .mapAsync(1)(offset => offset.commitScaladsl())
      .runWith(Sink.ignore)
  }
}
