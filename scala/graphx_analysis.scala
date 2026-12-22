// Partie 6 — Analyse du graphe stations–trajets avec GraphX (Scala, API RDD)
//
// Lancement (aucun notebook ouvert : le script a besoin des cœurs du cluster) :
//   docker compose exec jupyter spark-shell --name Pedali-P6-GraphX -i scala/graphx_analysis.scala < /dev/null
//
// Entrées  : lake/gold/graph_input/{vertices,edges}   (écrites par 06_graphes.ipynb)
// Sorties  : lake/gold/graphx/stations                (degrés, PageRank, composante, distance à la gare)
//            data/graphx_timings.json
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.sql.SparkSession

object PedaliGraphX {

  def chrono[T](nom: String)(bloc: => T): (String, Double, T) = {
    val t0 = System.nanoTime()
    val r = bloc
    val s = (System.nanoTime() - t0) / 1e9
    println(f"##   $nom%-32s $s%6.2f s")
    (nom, s, r)
  }

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    val sc = spark.sparkContext
    val lake = sys.env.getOrElse("PEDALI_LAKE", "s3a://lake")
    val workspace = sys.env.getOrElse("PEDALI_WORKSPACE", "/workspace")

    // 1. Un VertexId numérique unique (Long) par station : rang dans l'ordre des identifiants
    val stations = spark.read.parquet(s"$lake/gold/graph_input/vertices")
      .select("id", "city", "name").as[(String, String, String)].rdd
      .sortBy(_._1).zipWithIndex()
      .map { case ((id, ville, nom), vid) => (vid, (id, ville, nom)) }
      .cache()
    val idVersVid = sc.broadcast(stations.map { case (vid, (id, _, _)) => (id, vid) }.collectAsMap())

    // 2. Une arête orientée par couple (départ, arrivée), pondérée par le nombre de trajets
    val aretes = spark.read.parquet(s"$lake/gold/graph_input/edges")
      .select("src", "dst", "nb_trajets").as[(String, String, Long)].rdd
      .map { case (src, dst, nb) => Edge(idVersVid.value(src), idVersVid.value(dst), nb) }

    val graphe: Graph[(String, String, String), Long] = Graph(stations, aretes).cache()
    println(s"## Graphe GraphX : ${graphe.numVertices} sommets, ${graphe.numEdges} arêtes")

    // 3. Algorithmes : count() force le calcul (les RDD sont paresseux)
    println("## Temps d'exécution")
    val (n1, t1, degres) = chrono("degrés entrants et sortants") {
      val d = graphe.vertices.keys.map(v => (v, 0))
        .leftOuterJoin(graphe.inDegrees).leftOuterJoin(graphe.outDegrees)
        .mapValues { case ((_, in), out) => (in.getOrElse(0), out.getOrElse(0)) }.cache()
      d.count(); d
    }
    val (n2, t2, rangs) = chrono("PageRank (20 itérations)") {
      val r = graphe.staticPageRank(numIter = 20, resetProb = 0.15).vertices.cache()
      r.count(); r
    }
    val (n3, t3, _) = chrono("PageRank (convergence 0,0001)") {
      graphe.pageRank(tol = 0.0001, resetProb = 0.15).vertices.count()
    }
    val (n4, t4, composantes) = chrono("composantes connexes") {
      val c = graphe.connectedComponents().vertices.cache()
      c.count(); c
    }
    // Stations de référence : la gare principale (station -001) de chaque ville
    val gares = stations.filter { case (_, (id, _, _)) => id.endsWith("-001") }.keys.collect().toSeq
    val (n5, t5, chemins) = chrono("plus courts chemins vers les gares") {
      val p = ShortestPaths.run(graphe, gares).vertices.cache()
      p.count(); p
    }

    // 4. Résultats par station
    val nomParVid = sc.broadcast(stations.mapValues(_._1).collectAsMap())
    val resultat = stations.join(degres).join(rangs).join(composantes).join(chemins)
      .map { case (vid, (((((id, ville, nom), (in, out)), pr), cc), dist)) =>
        val proche = if (dist.isEmpty) None else Some(dist.minBy(_._2))
        (id, ville, nom, vid, in, out, pr, nomParVid.value(cc),
          proche.map(p => nomParVid.value(p._1)), proche.map(_._2))
      }
      .toDF("id", "city", "name", "vertex_id", "degre_entrant", "degre_sortant", "pagerank",
        "composante", "gare_reference", "etapes_vers_gare").cache()

    println("## Top 5 PageRank par ville")
    resultat.createOrReplaceTempView("r")
    spark.sql("""SELECT city, id, name, ROUND(pagerank, 3) pr, degre_entrant, degre_sortant FROM
                 (SELECT *, ROW_NUMBER() OVER (PARTITION BY city ORDER BY pagerank DESC, id) k FROM r)
                 WHERE k <= 5 ORDER BY city, pr DESC""")
      .collect().foreach(l => println(f"##   ${l.getString(0)}%-11s ${l.getString(1)}  ${l.getString(2)}%-34s PR ${l.get(3)}%-6s entrant ${l.get(4)}%-3s sortant ${l.get(5)}"))

    println("## Composantes connexes")
    spark.sql("SELECT composante, COUNT(*) n, CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(city))) v FROM r GROUP BY composante ORDER BY n DESC")
      .collect().foreach(l => println(s"##   composante ${l.get(0)} : ${l.get(1)} stations (${l.get(2)})"))

    println("## Plus courts chemins vers la gare principale (en nombre de trajets)")
    spark.sql("""SELECT city, gare_reference, ROUND(AVG(etapes_vers_gare), 2) m, MAX(etapes_vers_gare) x, COUNT(*) - COUNT(etapes_vers_gare) nr
                 FROM r GROUP BY city, gare_reference ORDER BY city""")
      .collect().foreach(l => println(s"##   ${l.get(0)} -> ${l.get(1)} : moyenne ${l.get(2)}, maximum ${l.get(3)}, non reliées ${l.get(4)}"))

    resultat.coalesce(1).write.mode("overwrite").parquet(s"$lake/gold/graphx/stations")
    println(s"## Résultats écrits dans $lake/gold/graphx/stations")

    val json = Seq((n1, t1), (n2, t2), (n3, t3), (n4, t4), (n5, t5))
      .map { case (n, t) => "  \"" + n + "\": " + "%.3f".formatLocal(java.util.Locale.US, t) }.mkString("{\n", ",\n", "\n}\n")
    java.nio.file.Files.write(java.nio.file.Paths.get(s"$workspace/data/graphx_timings.json"), json.getBytes("UTF-8"))
    println("## FIN")
  }
}

PedaliGraphX.run(spark)
System.exit(0)
