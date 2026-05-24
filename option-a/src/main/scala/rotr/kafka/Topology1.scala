package rotr.kafka

import org.apache.kafka.streams.scala.StreamsBuilder
import org.apache.kafka.streams.scala.kstream._
import org.apache.kafka.streams.scala.ImplicitConversions._
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde
import org.apache.avro.generic.GenericRecord
import java.util.Collections
import org.apache.kafka.streams.state.Stores
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.processor.api.{Processor, ProcessorContext, Record}

object Topology1 {
  def build(schemaRegistryUrl: String): StreamsBuilder = {
    val builder = new StreamsBuilder()

    val serdeConfig = Collections.singletonMap("schema.registry.url", schemaRegistryUrl)
    val avroSerde = new GenericAvroSerde()
    avroSerde.configure(serdeConfig, false)

    val rawOrders = builder.stream[String, GenericRecord]("game.orders.raw")(Consumed.`with`(Serdes.String(), avroSerde))

    val validatedStream = rawOrders.mapValues { order =>
      println(s"Topology1 mapValues() called for value: $order")
      order
    }

    // Sink branches
    validatedStream.to("game.orders.validated")(Produced.`with`(Serdes.String(), avroSerde))

    builder
  }
}
