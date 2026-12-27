// Partie 6, etape 3 : le meme graphe avec GraphX (API RDD en Scala).
//   docker compose exec -T jupyter spark-shell --master spark://spark-master:7077 \
//       --executor-memory 1g --conf spark.ui.showConsoleProgress=false \
//       -i graphes/partie6_graphx.scala < /dev/null
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

case class Mesure(tenant_id: String, algorithme: String, secondes: Double)
case class Ligne(tenant_id: String, id: String, `type`: String, vertex_id: Long,
                 in_degree: Int, out_degree: Int, degree: Int, composante: Long, pagerank: Double)

object Partie6GraphX extends Serializable {
  def chrono[T](f: => T): (T, Double) = {
    val t = System.nanoTime; val r = f; (r, (System.nanoTime - t) / 1e9)
  }

  def lancer(spark: org.apache.spark.sql.SparkSession): Unit = {
    import spark.implicits._
    val lake = sys.env.getOrElse("LAKE", "s3a://lake")
    val sortie = s"$lake/gold/graph_analysis"
    spark.sparkContext.setLogLevel("ERROR")

    // GraphX exige un VertexId de type Long. On trie les identifiants puis on les numerote :
    // chaque sommet recoit un numero unique et stable (un hachage pourrait creer des collisions).
    val sommets = spark.read.parquet(s"$lake/silver/graph/vertices")
    val numeros = sommets.select("id").as[String].rdd.sortBy(x => x).zipWithIndex.toDF("id", "vid").cache()
    val v = sommets.join(numeros, "id").cache()
    require(v.select("vid").distinct.count == sommets.count, "VertexId en double")

    // Chaque arete recoit les numeros et les tenants de ses deux extremites
    val aretes = spark.read.parquet(s"$lake/silver/graph/edges").drop("tenant_id")
      .join(v.select($"id".as("src"), $"vid".as("vsrc"), $"tenant_id".as("tsrc")), "src")
      .join(v.select($"id".as("dst"), $"vid".as("vdst"), $"tenant_id".as("tdst")), "dst")
      .cache()
    println(s"\nSommets : ${v.count}, aretes : ${aretes.count}, " +
      s"aretes inter-tenant ecartees : ${aretes.filter($"tsrc" =!= $"tdst").count}")

    val tenants = v.select("tenant_id").distinct.as[String].collect.sorted
    val resultats = tenants.map { t =>
      // Un graphe separe par tenant : aucune donnee d'une autre entreprise n'y entre
      val verticesRDD: RDD[(VertexId, (String, String))] = v.filter($"tenant_id" === t)
        .select("vid", "id", "type").as[(Long, String, String)].rdd.map { case (n, id, ty) => (n, (id, ty)) }
      val edgesRDD: RDD[Edge[String]] = aretes.filter($"tsrc" === t && $"tdst" === t)
        .select("vsrc", "vdst", "relation").as[(Long, Long, String)].rdd.map { case (s, d, r) => Edge(s, d, r) }
      val graphe = Graph(verticesRDD, edgesRDD).cache()
      graphe.vertices.count; graphe.edges.count           // chargement non compte dans les temps

      val (deg, tDeg) = chrono { val d = graphe.degrees.cache(); d.count; d }
      val (cc, tCc)   = chrono { val c = graphe.connectedComponents().vertices.cache(); c.count; c }
      val (pr, tPr)   = chrono { val p = graphe.pageRank(0.0001).vertices.cache(); p.count; p }

      val lignes = graphe.vertices
        .leftOuterJoin(graphe.inDegrees).leftOuterJoin(graphe.outDegrees).leftOuterJoin(deg)
        .join(cc).join(pr)
        .map { case (vid, (((((infos, in), out), d), c), p)) =>
          Ligne(t, infos._1, infos._2, vid, in.getOrElse(0), out.getOrElse(0), d.getOrElse(0), c, p) }
        .collect

      println(s"\n===== $t : ${graphe.numVertices} sommets, ${graphe.numEdges} aretes, " +
        s"${lignes.map(_.composante).distinct.length} composante(s) connexe(s) =====")
      println("Plus forts PageRank :")
      lignes.sortBy(-_.pagerank).take(5).foreach(l =>
        println(f"  ${l.id}%-26s ${l.`type`}%-9s pagerank ${l.pagerank}%6.2f   degre ${l.degree}"))
      (lignes, Seq(Mesure(t, "degres", tDeg), Mesure(t, "composantes connexes", tCc), Mesure(t, "pagerank", tPr)))
    }

    resultats.flatMap(_._1).toSeq.toDF.coalesce(1)
      .write.mode("overwrite").partitionBy("tenant_id").parquet(s"$sortie/graphx_metriques")
    resultats.flatMap(_._2).toSeq.toDF.coalesce(1)
      .write.mode("overwrite").partitionBy("tenant_id").parquet(s"$sortie/graphx_temps")
    println(s"\nResultats ecrits dans $sortie/graphx_metriques et $sortie/graphx_temps\n")
  }
}

Partie6GraphX.lancer(spark)
System.exit(0)
