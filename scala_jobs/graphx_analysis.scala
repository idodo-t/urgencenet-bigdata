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
  val outgoingWeight = graph.aggregateMessages[Double](
    ctx => ctx.sendToSrc(ctx.attr.toDouble),
    _ + _
  )
  val rankGraph = graph.mapVertices((_, _) => 1.0)
    .outerJoinVertices(outgoingWeight) {
      case (_, rank, weight) => (rank, weight.getOrElse(0.0))
    }

  val result = rankGraph.pregel(
    0.0, iterations, EdgeDirection.Out)(
    (id, attr, message) => {
      val rank = 0.15 / numVertices + 0.85 * message
      (rank, attr._2)
    },
    triplet => {
      if (triplet.srcAttr._2 > 0.0) {
        Iterator((triplet.dstId,
          triplet.srcAttr._1 * triplet.attr.toDouble / triplet.srcAttr._2))
      } else {
        Iterator.empty
      }
    },
    (a, b) => a + b
  )
  result.vertices.mapValues(_._1)
}

val metricsSchema = StructType(Array(
  StructField("facility_id", StringType, nullable = false),
  StructField("hospital_group", StringType, nullable = false),
  StructField("in_degree", IntegerType, nullable = false),
  StructField("out_degree", IntegerType, nullable = false),
  StructField("degree", IntegerType, nullable = false),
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

  val withIn = graph.vertices
    .mapValues(v => (v.id, v.hospital_group))
    .leftOuterJoin(graph.inDegrees)
    .mapValues { case ((id, hg), degree) =>
      (id, hg, degree.getOrElse(0))
    }
  val withOut = withIn.leftOuterJoin(graph.outDegrees)
    .mapValues { case ((id, hg, inD), degree) =>
      (id, hg, inD, degree.getOrElse(0))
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
