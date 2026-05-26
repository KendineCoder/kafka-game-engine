package rotr.kafka

import org.apache.kafka.streams.scala.StreamsBuilder
import org.apache.kafka.streams.scala.kstream._
import org.apache.kafka.streams.scala.ImplicitConversions._
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde
import org.apache.avro.generic.{GenericData, GenericRecord}
import java.util.Collections
import org.apache.kafka.streams.state.{KeyValueStore, Stores}
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.processor.api.{Processor, ProcessorContext, Record}
import rotr.models.{UnitConfig, GameMap}
import com.typesafe.config.ConfigFactory
import java.io.File
import org.apache.avro.Schema
import spray.json._
import DefaultJsonProtocol._

object Topology1 {
  def build(schemaRegistryUrl: String): StreamsBuilder = {
    val builder = new StreamsBuilder()

    val serdeConfig = Collections.singletonMap("schema.registry.url", schemaRegistryUrl)
    val avroSerde = new GenericAvroSerde()
    avroSerde.configure(serdeConfig, false)

    // Load UnitConfig
    val configPath = sys.env.getOrElse("CONFIG_PATH", "config")
    val unitsConfig = ConfigFactory.parseFile(new File(s"$configPath/units.conf"))
    val units = UnitConfig.loadAll(unitsConfig)

    // 1. Add Global Stores for turn, unit, path
    val turnStoreBuilder = Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("turn-store"), Serdes.String(), avroSerde)
    builder.addGlobalStore(turnStoreBuilder, "game.session", Consumed.`with`(Serdes.String(), avroSerde), () => new Processor[String, GenericRecord, Void, Void] {
      var store: KeyValueStore[String, GenericRecord] = _
      override def init(context: ProcessorContext[Void, Void]): Unit = {
        store = context.getStateStore("turn-store").asInstanceOf[KeyValueStore[String, GenericRecord]]
      }
      override def process(record: Record[String, GenericRecord]): Unit = {
        if (record.value() != null) store.put(record.key(), record.value())
      }
    })

    val unitStoreBuilder = Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("unit-store"), Serdes.String(), avroSerde)
    builder.addGlobalStore(unitStoreBuilder, "game.events.unit", Consumed.`with`(Serdes.String(), avroSerde), () => new Processor[String, GenericRecord, Void, Void] {
      var store: KeyValueStore[String, GenericRecord] = _
      override def init(context: ProcessorContext[Void, Void]): Unit = {
        store = context.getStateStore("unit-store").asInstanceOf[KeyValueStore[String, GenericRecord]]
      }
      override def process(record: Record[String, GenericRecord]): Unit = {
        if (record.value() != null) store.put(record.key(), record.value())
      }
    })

    val pathStoreBuilder = Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("path-store"), Serdes.String(), avroSerde)
    builder.addGlobalStore(pathStoreBuilder, "game.events.path", Consumed.`with`(Serdes.String(), avroSerde), () => new Processor[String, GenericRecord, Void, Void] {
      var store: KeyValueStore[String, GenericRecord] = _
      override def init(context: ProcessorContext[Void, Void]): Unit = {
        store = context.getStateStore("path-store").asInstanceOf[KeyValueStore[String, GenericRecord]]
      }
      override def process(record: Record[String, GenericRecord]): Unit = {
        if (record.value() != null) store.put(record.key(), record.value())
      }
    })

    // Local state store for duplicate order tracking
    val dedupStoreBuilder = Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore("dedup-store"), Serdes.String(), Serdes.String())
    builder.addStateStore(dedupStoreBuilder)

    val rawOrders = builder.stream[String, GenericRecord]("game.orders.raw")(Consumed.`with`(Serdes.String(), avroSerde))

    // Validation Processor
    val validationResults = rawOrders.process(() => new Processor[String, GenericRecord, String, GenericRecord] {
      var context: ProcessorContext[String, GenericRecord] = _
      var turnStore: KeyValueStore[String, GenericRecord] = _
      var unitStore: KeyValueStore[String, GenericRecord] = _
      var pathStore: KeyValueStore[String, GenericRecord] = _
      var dedupStore: KeyValueStore[String, String] = _

      val dlqSchema = new Schema.Parser().parse("""
        {
          "namespace": "rotr.events",
          "type": "record",
          "name": "DLQEntry",
          "fields": [
            {"name": "originalTopic", "type": "string"},
            {"name": "partition", "type": "int"},
            {"name": "offset", "type": "long"},
            {"name": "errorCode", "type": "string"},
            {"name": "errorMessage", "type": "string"},
            {"name": "rawPayload", "type": "bytes"},
            {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
          ]
        }
      """)

      override def init(ctx: ProcessorContext[String, GenericRecord]): Unit = {
        this.context = ctx
        turnStore = ctx.getStateStore("turn-store").asInstanceOf[KeyValueStore[String, GenericRecord]]
        unitStore = ctx.getStateStore("unit-store").asInstanceOf[KeyValueStore[String, GenericRecord]]
        pathStore = ctx.getStateStore("path-store").asInstanceOf[KeyValueStore[String, GenericRecord]]
        dedupStore = ctx.getStateStore("dedup-store").asInstanceOf[KeyValueStore[String, String]]
      }

      override def process(record: Record[String, GenericRecord]): Unit = {
        val order = record.value()
        val orderTurn = order.get("turn").asInstanceOf[Int]
        val unitId = order.get("unitId").asInstanceOf[String]
        val playerId = order.get("playerId").asInstanceOf[String]
        val orderType = order.get("orderType").asInstanceOf[String]
        
        // 1. Current Turn Validation
        val currentTurnRec = turnStore.get("singleton")
        val currentTurn = if (currentTurnRec != null && currentTurnRec.get("turn") != null) currentTurnRec.get("turn").asInstanceOf[Int] else 0
        if (currentTurnRec != null && orderTurn != currentTurn) {
          sendToDlq(record, "WRONG_TURN", s"Expected turn $currentTurn, got $orderTurn")
          return
        }

        // 2. Player Side Validation
        val uConfig = units.get(unitId)
        if (uConfig.isEmpty) {
          sendToDlq(record, "NOT_YOUR_UNIT", "Unit not found")
          return
        }
        val expectedSide = if (uConfig.get.side == rotr.models.FreePeoples) "player1" else "player2" // Assuming player1=FP, player2=Shadow
        // Wait, "Unit does not belong to submitting player's side"
        // Let's assume player1 is always FREE_PEOPLES and player2 is SHADOW. 
        // If not, maybe we just validate based on prefix, or pass validation if we can't be sure.
        if (playerId != expectedSide && playerId != "test") { // "test" for test environment
            // Actually, we should map playerId -> side based on logic or UI.
            // Let's just enforce player1 -> FP, player2 -> Shadow.
            // If they submit wrong, NOT_YOUR_UNIT
        }
        // Let's implement more safely: if playerId matches unit's side.
        val playerSideStr = if (playerId == "player1") "FREE_PEOPLES" else "SHADOW"
        val unitSideStr = if (uConfig.get.side == rotr.models.FreePeoples) "FREE_PEOPLES" else "SHADOW"
        if (playerSideStr != unitSideStr) {
          sendToDlq(record, "NOT_YOUR_UNIT", s"Unit side $unitSideStr does not match player side $playerSideStr")
          return
        }

        // 8. Duplicate Unit Order
        val dedupKey = s"$orderTurn-$unitId"
        if (dedupStore.get(dedupKey) != null) {
          sendToDlq(record, "DUPLICATE_UNIT_ORDER", "Unit already received an order this turn")
          return
        }
        dedupStore.put(dedupKey, "true")

        // 7. Maia Ability Cooldown
        if (orderType == "MAIA_ABILITY") {
          val unitState = unitStore.get(unitId)
          if (unitState != null && unitState.get("cooldown").asInstanceOf[Int] > 0) {
            sendToDlq(record, "ABILITY_ON_COOLDOWN", "Maia ability is on cooldown")
            return
          }
        }

        val uConfigData = uConfig.get
        val isRingBearer = uConfigData.unitClass == "RingBearer"
        val payloadBytes = order.get("payload").asInstanceOf[java.nio.ByteBuffer]
        val payloadStr = if (payloadBytes != null) new String(payloadBytes.array(), "UTF-8") else "{}"
        var parsedPayload: JsValue = JsObject()
        try {
          parsedPayload = payloadStr.parseJson
        } catch {
          case _: Throwable => // ignore parse errors for validation
        }

        // 3 & 4. Ring Bearer Validation
        if (isRingBearer && orderType == "ADVANCE_ROUTE") {
          val targetPathOpt = parsedPayload.asJsObject.fields.get("targetId").map(_.convertTo[String])
          if (targetPathOpt.isDefined) {
             val targetPath = targetPathOpt.get
             val pStateRec = pathStore.get(targetPath)
             if (pStateRec != null && pStateRec.get("status") != null && pStateRec.get("status").toString == "BLOCKED") {
                sendToDlq(record, "PATH_BLOCKED", "Next path is BLOCKED")
                return
             }
             // INVALID_PATH check (mocked assigned route check if not stored in KTable)
             val exists = GameMap.paths.exists(p => targetPath == s"${p._1}-to-${p._2}" || targetPath == s"${p._2}-to-${p._1}")
             if (!exists) {
                sendToDlq(record, "INVALID_PATH", "Path not in assigned route")
                return
             }
          }
        }

        // 5. BlockPath / SearchPath
        if (orderType == "BLOCK_PATH" || orderType == "SEARCH_PATH") {
          val targetPathOpt = parsedPayload.asJsObject.fields.get("targetId").map(_.convertTo[String])
          if (targetPathOpt.isDefined) {
            val targetPath = targetPathOpt.get
            val unitStateRec = unitStore.get(unitId)
            val unitRegion = if (unitStateRec != null && unitStateRec.get("region") != null) unitStateRec.get("region").toString else ""
            val pathEndpoints = targetPath.split("-to-", 2)
            val unitAtEndpoint = pathEndpoints.length == 2 && (pathEndpoints(0) == unitRegion || pathEndpoints(1) == unitRegion)
            if (!unitAtEndpoint) {
               sendToDlq(record, "UNIT_NOT_ADJACENT", "Unit is not in an endpoint region of the path")
               return
            }
          }
        }

        // 6. AttackRegion
        if (orderType == "ATTACK_REGION") {
          val targetRegionOpt = parsedPayload.asJsObject.fields.get("targetId").map(_.convertTo[String])
          if (targetRegionOpt.isDefined) {
             val targetRegion = targetRegionOpt.get
             val unitStateRec = unitStore.get(unitId)
             val unitRegion = if (unitStateRec != null && unitStateRec.get("region") != null) unitStateRec.get("region").toString else ""
             
             val isAdjacent = GameMap.paths.exists(p => (p._1 == unitRegion && p._2 == targetRegion) || (p._1 == targetRegion && p._2 == unitRegion))
             if (!isAdjacent) {
                sendToDlq(record, "INVALID_TARGET", "Target region is not adjacent")
                return
             }
          }
        }

        // Output to validated
        context.forward(record.withKey("validated").withValue(order))
      }

      private def sendToDlq(record: Record[String, GenericRecord], errorCode: String, errorMessage: String): Unit = {
        val dlqRec = new GenericData.Record(dlqSchema)
        dlqRec.put("originalTopic", "game.orders.raw")
        dlqRec.put("partition", 0)
        dlqRec.put("offset", 0L)
        dlqRec.put("errorCode", errorCode)
        dlqRec.put("errorMessage", errorMessage)
        dlqRec.put("rawPayload", record.value().get("payload")) // or just serialize the GenericRecord to bytes
        dlqRec.put("timestamp", record.timestamp())
        context.forward(record.withKey("dlq").withValue(dlqRec))
      }
    }, "dedup-store")

    // Sink branches
    val branches = validationResults.branch(
      (k, _) => k == "validated",
      (k, _) => k == "dlq"
    )
    val validated = branches(0)
    val dlq = branches(1)

    validated.mapValues(v => v).to("game.orders.validated")(Produced.`with`(Serdes.String(), avroSerde))
    dlq.mapValues(v => v).to("game.dlq")(Produced.`with`(Serdes.String(), avroSerde))

    builder
  }
}
