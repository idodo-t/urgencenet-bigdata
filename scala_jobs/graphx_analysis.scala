// GraphX : degres, composantes connexes et PageRank pondere sur les transferts.
// Lance avec :
// spark-shell --master spark://spark-master:7077 \
//   -i /workspace/scala_jobs/graphx_analysis.scala

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import spark.implicits._

case class VertexData(id: String, vertex_type: String, hospital_group: String)

val vertexPath = "s3a://lake/gold/graph_analysis/graphx_export_vertices/"
val edgePath = "s3a://lake/gold/graph_analysis/graphx_export_edges/"
val outputPath = "s3a://lake/gold/graph_analysis/graphx_metrics/"

val vertices = spark.read.parquet(vertexPath)
val edges = spark.read.parquet(edgePath)

val facilityVertices = vertices.filter($"vertex_type" === "FACILITY")
val transferEdges = edges.filter($"edge_type" === "TRANSFERRED_TO")

// Identifiant numerique unique et stable pour l'API GraphX.
val idMap = facilityVertices.select("id").distinct.rdd
  .map(_.getString(0)).sortBy(x => x).zipWithIndex().collectAsMap()
val bcIdMap = spark.sparkContext.broadcast(idMap)

val vertexData: RDD[(String, VertexData)] = facilityVertices.rdd.map { row =>
  (row.getString(0),
   VertexData(row.getString(0), row.getString(1), row.getString(2)))
}

def weightedPageRank(graph: Graph[VertexData, Long],
                     iterations: Int): RDD[(VertexId, Double)] = {
  val numVertices = graph.numVertices.toDouble
  require(numVertices > 0.0, "PageRank requires at least one vertex")
  val outgoingWeight = graph.aggregateMessages[Double](
    ctx => ctx.sendToSrc(ctx.attr.toDouble), _ + _).cache()
  var ranks: RDD[(VertexId, Double)] = graph.vertices.mapValues(_ => 1.0 / numVertices).cache()

  for (_ <- 0 until iterations) {
    val danglingMass = ranks.leftOuterJoin(outgoingWeight)
      .filter(_._2._2.isEmpty).values.map(_._1).sum()
    val rankedGraph = graph.outerJoinVertices(ranks) {
      case (_, _, rank) => rank.getOrElse(0.0)
    }.outerJoinVertices(outgoingWeight) {
      case (_, rank, weight) => (rank, weight.getOrElse(0.0))
    }
    val contributions = rankedGraph.aggregateMessages[Double](
      ctx => if (ctx.srcAttr._2 > 0.0) {
        ctx.sendToDst(ctx.srcAttr._1 * ctx.attr.toDouble / ctx.srcAttr._2)
      }, _ + _)
    val baseRank = (0.15 + 0.85 * danglingMass) / numVertices
    val nextRanks = graph.vertices.mapValues(_ => baseRank)
      .leftOuterJoin(contributions)
      .mapValues { case (base, incoming) => base + 0.85 * incoming.getOrElse(0.0) }
      .cache()
    ranks.unpersist(blocking = false)
    ranks = nextRanks
  }
  outgoingWeight.unpersist(blocking = false)
  ranks
}

val metricsSchema = StructType(Array(
  StructField("facility_id", StringType, nullable = false),
  StructField("hospital_group", StringType, nullable = false),
  StructField("in_degree", LongType, nullable = false),
  StructField("out_degree", LongType, nullable = false),
  StructField("degree", LongType, nullable = false),
  StructField("component", LongType, nullable = false),
  StructField("page_rank", DoubleType, nullable = false)
))

var allMetrics = spark.createDataFrame(
  spark.sparkContext.emptyRDD[Row], metricsSchema)

val groups = facilityVertices.select("hospital_group").distinct.rdd
  .map(_.getString(0)).collect()

for (group <- groups) {
  val groupVertices = vertexData
    .filter(_._2.hospital_group == group)
    .map { case (id, data) => (bcIdMap.value(id), data) }

  val groupEdges = transferEdges
    .filter($"src_hospital_group" === group && $"dst_hospital_group" === group)
    .groupBy("src", "dst").count()

  val edgeRDD: RDD[Edge[Long]] = groupEdges.rdd.flatMap { row =>
    val srcId = bcIdMap.value.get(row.getString(0))
    val dstId = bcIdMap.value.get(row.getString(1))
    val weight = row.getLong(2)
    srcId.zip(dstId).map { case (src, dst) => Edge(src, dst, weight) }
  }

  val graph = Graph(groupVertices, edgeRDD)
  val components = graph.connectedComponents().vertices
  val pageRanks = weightedPageRank(graph, 20)

  // Les arretes sont regroupees par paire avec leur poids (= nombre de transferts).
  // Les inDegrees/outDegrees natifs comptent les voisins, pas les transferts paralleles.
  val weightedInDegrees = graph.aggregateMessages[Long](
    ctx => ctx.sendToDst(ctx.attr), _ + _)
  val weightedOutDegrees = graph.aggregateMessages[Long](
    ctx => ctx.sendToSrc(ctx.attr), _ + _)

  val withIn = graph.vertices
    .mapValues(v => (v.id, v.hospital_group))
    .leftOuterJoin(weightedInDegrees)
    .mapValues { case ((id, hg), degree) =>
      (id, hg, degree.getOrElse(0L))
    }
  val withOut = withIn.leftOuterJoin(weightedOutDegrees)
    .mapValues { case ((id, hg, inD), degree) =>
      (id, hg, inD, degree.getOrElse(0L))
    }
  val withComponent = withOut.leftOuterJoin(components)
    .mapValues { case ((id, hg, inD, outD), component) =>
      (id, hg, inD, outD, component.getOrElse(0L))
    }
  val withPageRank = withComponent.leftOuterJoin(pageRanks)
    .mapValues { case ((id, hg, inD, outD, component), rank) =>
      (id, hg, inD, outD, component, rank.getOrElse(0.0))
    }

  val rows = withPageRank.map { case (_, (id, hg, inD, outD, component, rank)) =>
    Row(id, hg, inD, outD, inD + outD, component, rank)
  }
  val groupMetrics = spark.createDataFrame(rows, metricsSchema)
  allMetrics = allMetrics.unionByName(groupMetrics)
}

allMetrics.write.mode("overwrite").partitionBy("hospital_group").parquet(outputPath)
println("GraphX metrics ecrits dans " + outputPath)
println("Nombre d'etablissements metrics : " + allMetrics.count())
