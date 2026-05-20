package rotr.http

import akka.actor.typed.ActorSystem
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.Route
import spray.json.DefaultJsonProtocol._
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._

import spray.json.RootJsonFormat

// Simple case classes for requests
case class StartRequest(mode: String)
case class OrderRequest(playerId: String, unitId: String, orderType: String, payload: String, turn: Int)

// Updated ApiRouter with basic SSE and Kafka integration placeholders
import akka.http.scaladsl.model.sse.ServerSentEvent
import scala.concurrent.duration._
import akka.stream.scaladsl.Source
import rotr.kafka.EventProducer
import akka.http.scaladsl.model.headers._
import akka.http.scaladsl.model.HttpMethods._
import org.apache.avro.generic.GenericData

object ApiRouter {
  implicit val startRequestFormat: RootJsonFormat[StartRequest] = jsonFormat1(StartRequest)
  implicit val orderRequestFormat: RootJsonFormat[OrderRequest] = jsonFormat5(OrderRequest)

  def routes()(implicit system: ActorSystem[_]): Route = {
    import akka.http.scaladsl.marshalling.sse.EventStreamMarshalling._
    
    val corsHeaders = List(
      `Access-Control-Allow-Origin`.*,
      `Access-Control-Allow-Methods`(OPTIONS, POST, GET, PUT, DELETE),
      `Access-Control-Allow-Headers`("Origin", "X-Requested-With", "Content-Type", "Accept", "Authorization")
    )
    
    respondWithHeaders(corsHeaders) {
      options {
        complete("200 OK") // Handle preflight CORS requests
      } ~
      pathPrefix("game") {
        path("start") {
        post {
          entity(as[StartRequest]) { req =>
            complete(s"Game started in mode: ${req.mode}")
          }
        }
      } ~
      path("state") {
        get {
          complete("World state")
        }
      }
    } ~
    path("order") {
      post {
        entity(as[OrderRequest]) { req =>
          // Publish to game.orders.raw using EventProducer
          // Placeholder for schema-based generic record creation
          val record = new GenericData.Record(new org.apache.avro.Schema.Parser().parse("{\"type\":\"record\",\"name\":\"Dummy\",\"fields\":[]}"))
          EventProducer.publish("game.orders.raw", req.playerId, record)
          complete("202 Accepted")
        }
      }
    } ~
    pathPrefix("orders") {
      path("available") {
        get {
          parameters("unitId".as[String], "playerId".as[String]) { (unitId, playerId) =>
            complete(s"Available orders for $unitId (Player: $playerId)")
          }
        }
      }
    } ~
    pathPrefix("analysis") {
      path("routes") {
        get {
          // Pipeline 1 result (Light Side)
          complete("Route Risk Analysis - Calculated from WorldState")
        }
      } ~
      path("intercept") {
        get {
          // Pipeline 2 result (Dark Side)
          complete("Interception Plan Analysis - Calculated from WorldState")
        }
      }
    } ~
    path("events") {
      get {
        // Server-Sent Events stream
        // Would consume from game.broadcast, game.ring.position, game.ring.detection
        val events = Source.tick(1.second, 2.seconds, "dummy-event")
          .map(e => ServerSentEvent(e))
          .keepAlive(1.second, () => ServerSentEvent.heartbeat)
        complete(events)
      }
    } ~
    path("health") {
      get {
        complete("200 OK")
      }
    }
    } // Closes respondWithHeaders
  }
}
