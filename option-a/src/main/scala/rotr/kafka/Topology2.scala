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
import spray.json._
import DefaultJsonProtocol._
import rotr.models.UnitConfig
import com.typesafe.config.ConfigFactory
import java.io.File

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
  private var nazgulIds: List[String] = _

  override def init(context: ProcessorContext[String, GenericRecord]): Unit = {
    this.context = context
    this.unitStore = context.getStateStore("unit-store-t2")
    this.pathStore = context.getStateStore("path-store-t2")
    this.regionStore = context.getStateStore("region-store-t2")

    val configPath = sys.env.getOrElse("CONFIG_PATH", "config")
    val unitsConfig = ConfigFactory.parseFile(new File(s"$configPath/units.conf"))
    val units = UnitConfig.loadAll(unitsConfig)
    this.nazgulIds = units.values.filter(_.unitClass == "Nazgul").map(_.id).toList
  }

  override def process(record: Record[String, GenericRecord]): Unit = {
    val order = record.value()
    val orderType = order.get("orderType").toString

    if ((orderType == "ASSIGN_ROUTE" || orderType == "REDIRECT_UNIT") && order.get("routeRiskScore") == null) {
      
      val payloadBytes = order.get("payload").asInstanceOf[java.nio.ByteBuffer]
      val payloadStr = if (payloadBytes != null) new String(payloadBytes.array(), "UTF-8") else "{}"
      var routePaths: List[String] = List()
      try {
        val jsObj = payloadStr.parseJson.asJsObject
        routePaths = jsObj.fields.get("route").map(_.convertTo[List[String]]).getOrElse(List())
      } catch {
        case _: Throwable => 
      }

      var riskScore = 0

      // Get Nazguls active regions
      val activeNazguls = nazgulIds.flatMap { nId =>
        val state = unitStore.get(nId)
        if (state != null && state.get("status") != null && state.get("status").toString == "ACTIVE" && state.get("region") != null) {
          Some(state.get("region").toString)
        } else None
      }

      // Get all regions on the route
      val routeRegions = if (routePaths.isEmpty) Set.empty[String] else {
        val start = routePaths.head.split("-to-").head
        val rests = routePaths.map(_.split("-to-").last)
        (start :: rests).toSet
      }

      val nazgulProximityCount = activeNazguls.count { nReg =>
        routeRegions.exists(r => rotr.models.GameMap.distance(nReg, r) <= 2)
      }

      routePaths.foreach { pId =>
        val pState = pathStore.get(pId)
        if (pState != null) {
          riskScore += pState.get("surveillanceLevel").asInstanceOf[Int] * 3
          val status = pState.get("status").toString
          if (status == "BLOCKED") riskScore += 5
          if (status == "THREATENED") riskScore += 2
        }

        // Region risk
        val dest = pId.split("-to-").last
        val rState = regionStore.get(dest)
        if (rState != null) {
          riskScore += rState.get("threatLevel").asInstanceOf[Int]
        }
      }

      riskScore += nazgulProximityCount * 2

      order.put("routeRiskScore", riskScore)
      context.forward(record.withValue(order))
    }
  }

  override def close(): Unit = {}
}
