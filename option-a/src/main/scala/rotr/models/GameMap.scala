package rotr.models

object GameMap {
  val paths: List[(String, String)] = List(
    ("the-shire", "bree"),
    ("bree", "weathertop"),
    ("bree", "rivendell"),
    ("bree", "tharbad"),
    ("the-shire", "tharbad"),
    ("weathertop", "rivendell"),
    ("rivendell", "moria"),
    ("rivendell", "lothlorien"),
    ("moria", "lothlorien"),
    ("lothlorien", "emyn-muil"),
    ("lothlorien", "rohan-plains"),
    ("rohan-plains", "fangorn"),
    ("rohan-plains", "edoras"),
    ("rohan-plains", "minas-tirith"),
    ("fangorn", "isengard"),
    ("isengard", "rohan-plains"),
    ("tharbad", "fords-of-isen"),
    ("fords-of-isen", "isengard"),
    ("fords-of-isen", "helms-deep"),
    ("fords-of-isen", "edoras"),
    ("edoras", "helms-deep"),
    ("helms-deep", "isengard"),
    ("edoras", "minas-tirith"),
    ("emyn-muil", "dead-marshes"),
    ("emyn-muil", "ithilien"),
    ("dead-marshes", "ithilien"),
    ("dead-marshes", "mordor"),
    ("ithilien", "minas-tirith"),
    ("ithilien", "osgiliath"),
    ("ithilien", "cirith-ungol"),
    ("minas-tirith", "osgiliath"),
    ("osgiliath", "minas-morgul"),
    ("minas-morgul", "cirith-ungol"),
    ("minas-morgul", "mordor"),
    ("cirith-ungol", "mordor"),
    ("cirith-ungol", "mount-doom"),
    ("mordor", "mount-doom")
  )

  val adjacencyList: Map[String, List[String]] = {
    val bidirectional = paths.flatMap { case (from, to) => List((from, to), (to, from)) }
    bidirectional.groupBy(_._1).view.mapValues(_.map(_._2)).toMap
  }

  def distance(from: String, to: String): Int = {
    if (from == to) return 0
    if (!adjacencyList.contains(from) || !adjacencyList.contains(to)) return Int.MaxValue

    var queue = scala.collection.immutable.Queue((from, 0))
    var visited = Set(from)

    while (queue.nonEmpty) {
      val ((curr, dist), nextQueue) = queue.dequeue
      queue = nextQueue

      if (curr == to) return dist

      for (neighbor <- adjacencyList.getOrElse(curr, List.empty) if !visited.contains(neighbor)) {
        visited += neighbor
        queue = queue.enqueue((neighbor, dist + 1))
      }
    }
    Int.MaxValue
  }
}
