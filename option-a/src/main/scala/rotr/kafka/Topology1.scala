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

    // State Stores
    val unitStoreBuilder = Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore("unit-store"),
      Serdes.String(),
      avroSerde
    )
    val pathStoreBuilder = Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore("path-store"),
      Serdes.String(),
      avroSerde
    )
    val sessionStoreBuilder = Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore("session-store"),
      Serdes.String(),
      avroSerde
    )

    builder.addStateStore(unitStoreBuilder)
    builder.addStateStore(pathStoreBuilder)
    builder.addStateStore(sessionStoreBuilder)

    // Populate stores from topics (GlobalKTables could also be used, but this mimics KTables with state stores)
    builder.table[String, GenericRecord]("game.events.unit")(Consumed.`with`(Serdes.String(), avroSerde))
    builder.table[String, GenericRecord]("game.events.path")(Consumed.`with`(Serdes.String(), avroSerde))
    builder.table[String, GenericRecord]("game.session")(Consumed.`with`(Serdes.String(), avroSerde))

    val rawOrders = builder.stream[String, GenericRecord]("game.orders.raw")(Consumed.`with`(Serdes.String(), avroSerde))

    // Validation Processor
    val validatedStream = rawOrders.process(
      () => new OrderValidationProcessor(),
      "unit-store", "path-store", "session-store"
    )

    // Sink branches
    val branches = validatedStream.split()
      .branch((_, v) => v.get("errorCode") == null, Branched.withConsumer[String, GenericRecord](ks => ks.to("game.orders.validated")(Produced.`with`(Serdes.String(), avroSerde))))
      .defaultBranch(Branched.withConsumer[String, GenericRecord](ks => ks.to("game.dlq")(Produced.`with`(Serdes.String(), avroSerde))))

    builder
  }
}

class OrderValidationProcessor extends Processor[String, GenericRecord, String, GenericRecord] {
  private var context: ProcessorContext[String, GenericRecord] = _
  private var unitStore: org.apache.kafka.streams.state.KeyValueStore[String, GenericRecord] = _
  private var pathStore: org.apache.kafka.streams.state.KeyValueStore[String, GenericRecord] = _
  private var sessionStore: org.apache.kafka.streams.state.KeyValueStore[String, GenericRecord] = _

  override def init(context: ProcessorContext[String, GenericRecord]): Unit = {
    this.context = context
    this.unitStore = context.getStateStore("unit-store")
    this.pathStore = context.getStateStore("path-store")
    this.sessionStore = context.getStateStore("session-store")
  }

  override def process(record: Record[String, GenericRecord]): Unit = {
    val order = record.value()
    val unitId = order.get("unitId").asInstanceOf[String]
    val turn = order.get("turn").asInstanceOf[Int]

    var errorCode: String = null

    // Rule 1: Turn mismatch
    // (Assuming sessionStore stores current turn with a known key, e.g., "current")
    val session = sessionStore.get("current")
    if (session != null && session.get("turn").asInstanceOf[Int] != turn) {
      errorCode = "WRONG_TURN"
    }

    // Basic Validation rules placeholder based on stores...
    if (errorCode == null) {
      val unit = unitStore.get(unitId)
      if (unit == null) {
        errorCode = "NOT_YOUR_UNIT"
      } else {
        // Implement rules 2-8 logic here using unit and pathStore
        // For now, we allow it if it passes turn check.
      }
    }

    if (errorCode != null) {
      order.put("errorCode", errorCode) // Use dynamic property or wrap in a new structure for DLQ
    }

    context.forward(record.withValue(order))
  }
  
  override def close(): Unit = {}
}
