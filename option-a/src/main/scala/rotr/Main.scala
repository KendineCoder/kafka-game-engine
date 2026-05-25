package rotr

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import akka.http.scaladsl.Http
import akka.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity}
import rotr.actors.{PathActor, RegionActor, RingBearerActor, UnitActor, WorldStateActor}
import rotr.http.ApiRouter
import rotr.kafka.{EventProducer, OrderConsumer, Topology1, Topology2}
import akka.actor.typed.SupervisorStrategy
import scala.concurrent.duration._
import akka.actor.typed.scaladsl.Behaviors.Supervise
import rotr.models.UnitConfig
import com.typesafe.config.ConfigFactory
import org.apache.kafka.streams.KafkaStreams
import java.io.File
import scala.util.{Failure, Success}

object Main {
  def main(args: Array[String]): Unit = {
    // Determine configuration paths
    val configPath = sys.env.getOrElse("CONFIG_DIR", "/app/config")
    val unitsConfig = ConfigFactory.parseFile(new File(s"$configPath/units.conf"))
    
    // Load units
    val units = UnitConfig.loadAll(unitsConfig)
    
    ActorSystem[Nothing](Behaviors.setup[Nothing] { ctx =>
      implicit val system = ctx.system
      import system.executionContext

      val bootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
      val schemaRegistryUrl = sys.env.getOrElse("SCHEMA_REGISTRY_URL", "http://localhost:8081")

      // Initialize Sharding
      val sharding = ClusterSharding(system)

      // Initialize UnitActors
      sharding.init(Entity(UnitActor.TypeKey) { entityContext =>
        val unitId = entityContext.entityId
        // Find config, fallback to dummy if not found for some reason
        val config = units.getOrElse(unitId, units.values.head) 
        UnitActor(unitId, config)
      })

      // Initialize PathActors
      sharding.init(Entity(PathActor.TypeKey) { entityContext =>
        PathActor(entityContext.entityId)
      })

      sharding.init(Entity(RegionActor.TypeKey) { entityContext =>
        RegionActor(entityContext.entityId, "NEUTRAL", 0)
      })

      // Initialize RingBearerActor
      sharding.init(Entity(RingBearerActor.TypeKey) { _ =>
        RingBearerActor("the-shire")
      })

      // Initialize WorldStateActor
      sharding.init(Entity(WorldStateActor.TypeKey) { _ =>
        WorldStateActor()
      })
      
      // Initialize AnalysisActor as Cluster Singleton
      val analysisSingleton = akka.cluster.typed.ClusterSingleton(system).init(
        akka.cluster.typed.SingletonActor(rotr.actors.AnalysisActor(), "AnalysisActor")
      )

      // Initialize Kafka Producers & Consumers
      EventProducer.init(schemaRegistryUrl, bootstrapServers)
      OrderConsumer.start(schemaRegistryUrl, bootstrapServers, units)

      // Start Kafka Streams Topologies
      val t1Props = new java.util.Properties()
      t1Props.put(org.apache.kafka.streams.StreamsConfig.APPLICATION_ID_CONFIG, "topology-1-app")
      t1Props.put(org.apache.kafka.streams.StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
      
      val t2Props = new java.util.Properties()
      t2Props.put(org.apache.kafka.streams.StreamsConfig.APPLICATION_ID_CONFIG, "topology-2-app")
      t2Props.put(org.apache.kafka.streams.StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)

      val streams1 = new KafkaStreams(Topology1.build(schemaRegistryUrl).build(), t1Props)
      streams1.start()

      val streams2 = new KafkaStreams(Topology2.build(schemaRegistryUrl).build(), t2Props)
      streams2.start()

      // Start HTTP Server
      val routes = ApiRouter.routes(schemaRegistryUrl, bootstrapServers, units)
      val port = 8080
      Http().newServerAt("0.0.0.0", port).bind(routes).onComplete {
        case Success(binding) =>
          system.log.info(s"Server online at http://0.0.0.0:$port/")
        case Failure(ex) =>
          system.log.error(s"Failed to bind HTTP endpoint, terminating system", ex)
          system.terminate()
      }

      Behaviors.empty
    }, "RotrSystem")
  }
}
