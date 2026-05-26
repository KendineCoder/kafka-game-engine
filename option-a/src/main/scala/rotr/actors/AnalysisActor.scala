package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.cluster.sharding.typed.scaladsl.ClusterSharding
import akka.util.Timeout
import rotr.models.{UnitConfig, GameMap}
import com.typesafe.config.ConfigFactory
import java.io.File

import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.{Failure, Success}

object AnalysisActor {
  sealed trait Command
  case class GetRouteRisk(replyTo: ActorRef[RouteRiskResponse]) extends Command
  case class GetInterception(replyTo: ActorRef[InterceptResponse]) extends Command

  case class RouteRiskResponse(routes: List[RouteRisk])
  case class RouteRisk(name: String, riskScore: Int, pathIds: List[String], blockedPaths: Int, nazgulProximity: Int)

  case class InterceptResponse(intercepts: List[InterceptPlan])
  case class InterceptPlan(nazgul: String, route: String, interceptWindow: Double, score: Double)

  def apply(): Behavior[Command] = Behaviors.setup { ctx =>
    implicit val ec = ctx.executionContext
    implicit val timeout: Timeout = 3.seconds
    val sharding = ClusterSharding(ctx.system)

    Behaviors.receiveMessage {
      case GetRouteRisk(replyTo) =>
        val f = computeRouteRisk(sharding)
        f.onComplete {
          case Success(res) => replyTo ! RouteRiskResponse(res)
          case Failure(ex) => ctx.log.error("Failed to compute route risk", ex)
        }
        Behaviors.same

      case GetInterception(replyTo) =>
        val f = computeInterception(sharding)
        f.onComplete {
          case Success(res) => replyTo ! InterceptResponse(res)
          case Failure(ex) => ctx.log.error("Failed to compute interception", ex)
        }
        Behaviors.same
    }
  }

  private def computeRouteRisk(sharding: ClusterSharding)(implicit ec: scala.concurrent.ExecutionContext, timeout: Timeout): Future[List[RouteRisk]] = {
    // 1. Fetch all regions
    val regionIds = GameMap.paths.flatMap(p => List(p._1, p._2)).distinct
    val regionStatesF = Future.sequence(regionIds.map(r => sharding.entityRefFor(RegionActor.TypeKey, r).ask(ref => RegionActor.GetState(ref))))
    
    // 2. Fetch all paths
    val pathIds = GameMap.paths.map(p => s"${p._1}-to-${p._2}")
    val pathStatesF = Future.sequence(pathIds.map(p => sharding.entityRefFor(PathActor.TypeKey, p).ask(ref => PathActor.GetState(ref))))
    
    // 3. Fetch Nazgul locations (from UnitActor)
    val configPath = sys.env.getOrElse("CONFIG_PATH", "config")
    val unitsConfig = ConfigFactory.parseFile(new File(s"$configPath/units.conf"))
    val units = UnitConfig.loadAll(unitsConfig)
    val nazgulIds = units.values.filter(_.unitClass == "Nazgul").map(_.id).toList
    val unitStatesF = Future.sequence(nazgulIds.map(u => sharding.entityRefFor(UnitActor.TypeKey, u).ask(ref => UnitActor.GetState(ref))))

    for {
      regions <- regionStatesF
      paths <- pathStatesF
      nazguls <- unitStatesF
    } yield {
      val regionMap = regions.map(r => r.id -> r).toMap
      val pathMap = paths.map(p => p.id -> p).toMap
      val nazgulRegions = nazguls.map(_.region).toSet

      // Compute for the 4 routes
      val routes = List(
        ("Route 1 (Fellowship)", List("the-shire-to-bree", "bree-to-weathertop", "weathertop-to-rivendell", "rivendell-to-moria", "moria-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-ithilien", "ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom")),
        ("Route 2 (Northern Bypass)", List("the-shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-dead-marshes", "dead-marshes-to-ithilien", "ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom")),
        ("Route 3 (Dark Route)", List("the-shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-dead-marshes", "dead-marshes-to-mordor", "mordor-to-mount-doom")),
        ("Route 4 (Southern Corridor)", List("the-shire-to-tharbad", "tharbad-to-fords-of-isen", "fords-of-isen-to-edoras", "edoras-to-minas-tirith", "minas-tirith-to-osgiliath", "osgiliath-to-minas-morgul", "minas-morgul-to-cirith-ungol", "cirith-ungol-to-mount-doom"))
      )

      routes.map { case (name, routePathIds) =>
        var risk = 0
        var blockedCount = 0
        var threatenedCount = 0
        
        // Get all regions on the route
        val routeRegions = if (routePathIds.isEmpty) Set.empty[String] else {
          val start = routePathIds.head.split("-to-").head
          val rests = routePathIds.map(_.split("-to-").last)
          (start :: rests).toSet
        }

        // Count Nazguls within 2 graph hops of any region on this route
        val localNazgulProximityCount = nazguls.count { state =>
          state.status == "ACTIVE" && state.region.nonEmpty && routeRegions.exists(r => GameMap.distance(state.region, r) <= 2)
        }

        routePathIds.foreach { pId =>
          val pState = pathMap.get(pId)
          pState.foreach { ps =>
            risk += ps.surveillanceLevel * 3
            if (ps.status == "BLOCKED") blockedCount += 1
            if (ps.status == "THREATENED") threatenedCount += 1
          }
          
          // Get destination region
          val dest = pId.split("-to-").last
          val rState = regionMap.get(dest)
          rState.foreach { rs =>
            risk += rs.threatLevel
          }
        }
        
        risk += blockedCount * 5
        risk += threatenedCount * 2
        risk += localNazgulProximityCount * 2
        
        RouteRisk(name, risk, routePathIds, blockedCount, localNazgulProximityCount)
      }.sortBy(_.riskScore)
    }
  }

  private def computeInterception(sharding: ClusterSharding)(implicit ec: scala.concurrent.ExecutionContext, timeout: Timeout): Future[List[InterceptPlan]] = {
    // 1. Fetch RB State
    val rbStateF = sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask(ref => RingBearerActor.GetState(ref))
    
    // 2. Fetch Nazgul locations
    val configPath = sys.env.getOrElse("CONFIG_PATH", "config")
    val unitsConfig = ConfigFactory.parseFile(new File(s"$configPath/units.conf"))
    val units = UnitConfig.loadAll(unitsConfig)
    val nazgulIds = units.values.filter(_.unitClass == "Nazgul").map(_.id).toList
    val unitStatesF = Future.sequence(nazgulIds.map(u => sharding.entityRefFor(UnitActor.TypeKey, u).ask(ref => UnitActor.GetState(ref)).map(s => (u, s))))

    for {
      rbState <- rbStateF
      nazguls <- unitStatesF
    } yield {
      // Mock distance map (In real game, implement BFS over GameMap.paths)
      // Since it's a small graph, we can approximate BFS here
      val graph = scala.collection.mutable.Map[String, List[String]]().withDefaultValue(List.empty)
      GameMap.paths.foreach { case (a, b) =>
        graph(a) = b :: graph(a)
        graph(b) = a :: graph(b)
      }

      def distance(start: String, end: String): Int = {
        if (start == end) return 0
        var q = List((start, 0))
        var visited = Set(start)
        while(q.nonEmpty) {
          val (curr, dist) = q.head
          q = q.tail
          if (curr == end) return dist
          graph(curr).filterNot(visited).foreach { n =>
            visited += n
            q = q :+ ((n, dist + 1))
          }
        }
        999
      }

      val routes = List(
        ("Route 1 (Fellowship)", List("the-shire-to-bree", "bree-to-weathertop", "weathertop-to-rivendell", "rivendell-to-moria", "moria-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-ithilien", "ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom")),
        ("Route 2 (Northern Bypass)", List("the-shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-dead-marshes", "dead-marshes-to-ithilien", "ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom")),
        ("Route 3 (Dark Route)", List("the-shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-dead-marshes", "dead-marshes-to-mordor", "mordor-to-mount-doom")),
        ("Route 4 (Southern Corridor)", List("the-shire-to-tharbad", "tharbad-to-fords-of-isen", "fords-of-isen-to-edoras", "edoras-to-minas-tirith", "minas-tirith-to-osgiliath", "osgiliath-to-minas-morgul", "minas-morgul-to-cirith-ungol", "cirith-ungol-to-mount-doom"))
      )

      nazguls.flatMap { case (nId, nState) =>
        routes.map { case (routeName, routePaths) =>
          // turnsToReach for RB
          val routeLength = routePaths.length.toDouble
          val rbIdx = rbState.routeIdx
          val rbTurnsToReach = if (rbState.route == routePaths) (routeLength - rbIdx) else routeLength
          
          // turnsToIntercept for Nazgul (shortest distance to any point on the remaining route)
          val remainingDestinations = routePaths.drop(rbIdx.toInt).map(_.split("-to-").last)
          val dists = remainingDestinations.map(dest => distance(nState.region, dest))
          val turnsToIntercept = if (dists.isEmpty) 999.0 else dists.min.toDouble
          
          val interceptWindow = rbTurnsToReach - turnsToIntercept
          val score = if (interceptWindow >= 0) 1.0 - (turnsToIntercept / routeLength) else 0.0
          
          InterceptPlan(nId, routeName, interceptWindow, score)
        }
      }.sortBy(-_.score)
    }
  }
}
