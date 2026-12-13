// Partie 6 • Spark 3.5.8, Scala 2.12.18. Dans spark-shell, utiliser :load puis appeler GraphXBilal.
import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.hadoop.fs.Path

object GraphXBilal extends Serializable {
  // Les identifiants sont attribués explicitement et restent stables entre les exécutions.
  val miniV = Seq(
    (101L,"Tenant_A","USER","Bilal"), (102L,"Tenant_A","ROLE","Admin"),
    (103L,"Tenant_A","RESOURCE","Dashboard"), (201L,"Tenant_B","USER","Haitam"),
    (202L,"Tenant_B","ROLE","Manager"), (203L,"Tenant_B","RESOURCE","Reports"))
  val miniE = Seq(
    (101L,102L,"Tenant_A","HAS_ROLE"), (102L,103L,"Tenant_A","CAN_ACCESS"),
    (201L,202L,"Tenant_B","HAS_ROLE"), (202L,203L,"Tenant_B","CAN_ACCESS"))
  val extraV = Seq(
    (104L,"Tenant_A","USER","Salma"), (105L,"Tenant_A","ROLE","Reader"),
    (106L,"Tenant_A","RESOURCE","Invoices"), (107L,"Tenant_A","ROLE","Auditor"),
    (204L,"Tenant_B","USER","Amine"), (205L,"Tenant_B","ROLE","Reader"),
    (206L,"Tenant_B","RESOURCE","Catalog"), (207L,"Tenant_B","USER","Nour"))
  val extraE = Seq(
    (101L,105L,"Tenant_A","HAS_ROLE"), (101L,107L,"Tenant_A","HAS_ROLE"),
    (104L,105L,"Tenant_A","HAS_ROLE"), (105L,103L,"Tenant_A","CAN_ACCESS"),
    (107L,103L,"Tenant_A","CAN_ACCESS"), (102L,106L,"Tenant_A","CAN_ACCESS"),
    (204L,205L,"Tenant_B","HAS_ROLE"), (205L,206L,"Tenant_B","CAN_ACCESS"),
    (202L,206L,"Tenant_B","CAN_ACCESS"))

  // Vérifier les deux extrémités AVANT de séparer les tenants.
  def invalidEdges(v: DataFrame, e: DataFrame): DataFrame = {
    import org.apache.spark.sql.functions.{coalesce, col, lit}
    val src = v.select(col("id").as("src"), col("tenant_id").as("ts"), col("type").as("ks"))
    val dst = v.select(col("id").as("dst"), col("tenant_id").as("td"), col("type").as("kd"))
    val validType =
      (col("relationship") === "HAS_ROLE" && col("ks") === "USER" && col("kd") === "ROLE") ||
      (col("relationship") === "CAN_ACCESS" && col("ks") === "ROLE" && col("kd") === "RESOURCE")
    val ok = col("tenant_id") === col("ts") && col("ts") === col("td") && validType
    e.join(src,Seq("src"),"left").join(dst,Seq("dst"),"left").filter(!coalesce(ok,lit(false)))
  }

  def validate(v: DataFrame, e: DataFrame): Unit = {
    require(v.na.drop().count() == v.count(), "Sommet incomplet")
    require(v.select("id").distinct().count() == v.count(), "Collision de VertexId")
    require(e.distinct().count() == e.count(), "Arête dupliquée")
    val errors = invalidEdges(v,e).take(5)
    require(errors.isEmpty, "Arêtes invalides : " + errors.mkString(", "))
  }

  // Ne jamais remplacer un chemin existant. Comparer les données dans les deux sens.
  def parquetChecked(df: DataFrame, target: String, partition: Boolean): DataFrame = {
    val ss = df.sparkSession
    val p = new Path(target)
    if (!p.getFileSystem(ss.sparkContext.hadoopConfiguration).exists(p)) {
      val writer = df.write.mode("errorifexists")
      if (partition) writer.partitionBy("tenant_id").parquet(target)
      else writer.parquet(target)
    }
    val back = ss.read.parquet(target).selectExpr(df.columns: _*)
    require(df.exceptAll(back).take(1).isEmpty && back.exceptAll(df).take(1).isEmpty,
      s"Contenu différent dans $target. Vérifier la version du jeu de données.")
    back
  }

  def run(ss: SparkSession, root: String = "s3a://lake", mini: Boolean = false): Unit = {
    import ss.implicits._
    val sc = ss.sparkContext
    sc.setLogLevel("WARN")
    val version = if (mini) "demo6_v1" else "saas_v1"
    val v0 = (if (mini) miniV else miniV ++ extraV).toDF("id","tenant_id","type","name")
    val e0 = (if (mini) miniE else miniE ++ extraE).toDF("src","dst","tenant_id","relationship")

    // Test négatif isolé. L'arête 101 -> 202 ne passe jamais dans les données partagées.
    val bad = Seq((101L,202L,"Tenant_A","HAS_ROLE")).toDF("src","dst","tenant_id","relationship")
    require(invalidEdges(v0,bad).count() == 1, "Lien inter-tenant non détecté")
    println("TEST NEGATIF OK | 101 -> 202 détecté et exclu")
    validate(v0,e0)
    val base = s"$root/silver/graph/$version"
    val v = parquetChecked(v0,s"$base/vertices",false)
    val e = parquetChecked(e0,s"$base/edges",false)
    validate(v,e)
    println(s"ISOLATION OK | $version | sommets=${v.count()} | arêtes=${e.count()}")

    val output = v.select("tenant_id").distinct().as[String].collect().sorted.map { tenant =>
      sc.setJobGroup(s"graphx-$tenant",s"GraphX par tenant — $tenant")
      val vr = v.filter($"tenant_id" === tenant).rdd.map(r =>
        (r.getLong(0), (r.getString(1),r.getString(2),r.getString(3))))
      val er = e.filter($"tenant_id" === tenant).rdd.map(r =>
        Edge(r.getLong(0),r.getLong(1),r.getString(3)))
      val g = Graph(vr,er).cache()
      val n = g.numVertices
      val m = g.numEdges
      val withDegrees = g.vertices.leftJoin(g.inDegrees)((_,a,d) => (a,d.getOrElse(0)))
        .leftJoin(g.outDegrees)((_,a,d) => (a._1,a._2,d.getOrElse(0)))
        .leftJoin(g.degrees)((_,a,d) => (a._1,a._2,a._3,d.getOrElse(0)))
      val cc = g.connectedComponents()
      val pr = g.pageRank(0.0001)
      val rows = withDegrees.join(cc.vertices).join(pr.vertices).map {
        case (id, ((((tid,kind,name),in,out,total),component),score)) =>
          (id,tid,kind,name,in,out,total,component,score)
      }.toDF("id","tenant_id","type","name","in_degree","out_degree","degree","component_id","pagerank").cache()
      val values = rows.collect() // Petit jeu pédagogique de 3 ou 7 sommets par tenant.
      require(values.length == n && values.forall(r => r.getString(1) == tenant))
      require(values.map(_.getInt(4)).sum == m && values.map(_.getInt(5)).sum == m)
      require(values.forall(r => r.getInt(4) + r.getInt(5) == r.getInt(6)))
      require(values.forall(r => java.lang.Double.isFinite(r.getDouble(8)) && r.getDouble(8) >= 0))
      val components = values.map(_.getLong(7)).distinct.sorted
      val expected = if (tenant == "Tenant_A") Seq(101L) else if (mini) Seq(201L) else Seq(201L,207L)
      require(components.toSeq == expected, "Composantes inattendues")
      if (mini) {
        val scores = Map(1L -> 0.553250, 2L -> 1.023513, 3L -> 1.423237)
        require(values.forall(r => math.abs(r.getDouble(8) - scores(r.getLong(0) % 100)) < 0.00001))
      } else if (tenant == "Tenant_B") {
        require(values.exists(r => r.getLong(0) == 207 && r.getInt(6) == 0))
      }
      println(s"$tenant | sommets=$n | arêtes=$m | composantes=${components.mkString(",")}")
      rows.orderBy($"id").show(false)
      pr.unpersist(false)
      cc.unpersist(false)
      g.unpersist(false)
      sc.clearJobGroup()
      rows
    }
    val result = output.reduce((a,b) => a.unionByName(b))
    val target = s"$root/gold/graph_analysis/graphx/$version"
    try {
      val reloaded = parquetChecked(result,target,true)
      println(s"GRAPHX SUCCESS | ${reloaded.count()} lignes relues | $target")
    } finally {
      output.foreach(_.unpersist())
      sc.clearJobGroup()
    }
  }
}
