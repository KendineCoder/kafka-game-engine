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

object Topology2 {
  def build(schemaRegistryUrl: String): StreamsBuilder = {
    val builder = new StreamsBuilder()

    val serdeConfig = Collections.singletonMap("schema.registry.url", schemaRegistryUrl)
    val avroSerde = new GenericAvroSerde()
    avroSerde.configure(serdeConfig, false)

    // State Stores
    val unitStoreBuilder = Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore("unit-store-t2"),
      Serdes.String(),
      avroSerde
    )
    val pathStoreBuilder = Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore("path-store-t2"),
      Serdes.String(),
      avroSerde
    )
    val regionStoreBuilder = Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore("region-store-t2"),
      Serdes.String(),
      avroSerde
    )

    builder.addStateStore(unitStoreBuilder)
    builder.addStateStore(pathStoreBuilder)
    builder.addStateStore(regionStoreBuilder)

    builder.table[String, GenericRecord]("game.events.unit")(Consumed.`with`(Serdes.String(), avroSerde))
    builder.table[String, GenericRecord]("game.events.path")(Consumed.`with`(Serdes.String(), avroSerde))
    builder.table[String, GenericRecord]("game.events.region")(Consumed.`with`(Serdes.String(), avroSerde))

    val validatedOrders = builder.stream[String, GenericRecord]("game.orders.validated")(Consumed.`with`(Serdes.String(), avroSerde))

    val enrichedOrders = validatedOrders.process(
      () => new RiskEnrichmentProcessor(),
      "unit-store-t2", "path-store-t2", "region-store-t2"
    )

    // Re-emit enriched records back if needed, or filter.
    enrichedOrders
      .filter((_, v) => v.get("routeRiskScore") != null) // Only re-emit if enriched
      .to("game.orders.validated")(Produced.`with`(Serdes.String(), avroSerde))

    builder
  }
}

class RiskEnrichmentProcessor extends Processor[String, GenericRecord, String, GenericRecord] {
  private var context: ProcessorContext[String, GenericRecord] = _
  private var unitStore: org.apache.kafka.streams.state.KeyValueStore[String, GenericRecord] = _
  private var pathStore: org.apache.kafka.streams.state.KeyValueStore[String, GenericRecord] = _
  private var regionStore: org.apache.kafka.streams.state.KeyValueStore[String, GenericRecord] = _

  override def init(context: ProcessorContext[String, GenericRecord]): Unit = {
    this.context = context
    this.unitStore = context.getStateStore("unit-store-t2")
    this.pathStore = context.getStateStore("path-store-t2")
    this.regionStore = context.getStateStore("region-store-t2")
  }

  override def process(record: Record[String, GenericRecord]): Unit = {
    val order = record.value()
    val orderType = order.get("orderType").toString

    if ((orderType == "ASSIGN_ROUTE" || orderType == "REDIRECT_UNIT") && order.get("routeRiskScore") == null) {
      
      // Calculate risk score based on Topology 2 formula
      // riskScore = sum(region.threatLevel) + sum(path.surveillanceLevel)*3 + count(THREATENED)*2 + count(BLOCKED)*5 + nazgulProximityCount*2
      
      var riskScore = 0

      // Simplified dummy payload parsing for route. In reality, decode Avro bytes or nested list
      // Dummy logic for testing
      riskScore += 10 

      order.put("routeRiskScore", riskScore)
      context.forward(record.withValue(order))
    }
  }

  override def close(): Unit = {}
}
