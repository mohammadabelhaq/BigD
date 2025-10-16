import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.broadcast.Broadcast
import scala.util.matching.Regex

object ElonTweetStats {

  private def pickCol(df: DataFrame, candidates: Seq[String]): String =
    df.columns.find(c => candidates.exists(_ == c.toLowerCase)).getOrElse(candidates.head)

  private def normalizeKeywords(raw: String): Array[String] =
    Option(raw).map(_.split(",").toSeq.map(_.trim.toLowerCase).filter(_.nonEmpty).distinct).getOrElse(Seq.empty).toArray

  private def wordCount(text: String): Int =
    Option(text).map(_.trim.split("\\s+").count(_.nonEmpty)).getOrElse(0)

  private def containsKw(text: String, kw: String): Boolean = {
    if (text == null) false
    else {
      val rx = ("""(?i)(?<!\w)""" + Regex.quote(kw) + """(?!\w)""").r
      rx.findFirstIn(text).nonEmpty
    }
  }

  private def occCount(text: String, kw: String): Int = {
    if (text == null) 0
    else {
      val rx = ("""(?i)(?<!\w)""" + Regex.quote(kw) + """(?!\w)""").r
      rx.findAllMatchIn(text).length
    }
  }

  def main(args: Array[String]): Unit = {
    val inPath  = if (args.length >= 1) args(0) else "elonmusk_tweets.csv"
    val kwRaw   = if (args.length >= 2) args(1) else ""
    val outBase = if (args.length >= 3) Some(args(2)) else None

val spark = SparkSession.builder()
  .appName("ElonTweetStats")
  .master("local[*]")
  .getOrCreate()

    import spark.implicits._

    val df0 = spark.read.option("header","true").option("multiLine","true").option("escape","\"").csv(inPath)

    val textCol = pickCol(df0, Seq("text","tweet","full_text","content","body"))
    val timeCol = pickCol(df0, Seq("created_at","date","datetime","time","timestamp","posted_at"))

    val df = df0
      .withColumn("raw_text", coalesce(col(textCol), lit("")))
      .withColumn("raw_ts", col(timeCol))
      .withColumn("created_at", coalesce(to_timestamp(col("raw_ts")), to_timestamp(col("raw_ts"), "yyyy-MM-dd HH:mm:ss")))
      .withColumn("date", to_date(col("created_at")))
      .select("date","raw_text")

    val kws = normalizeKeywords(kwRaw)
    val bcKws: Broadcast[Array[String]] = spark.sparkContext.broadcast(kws)

    val base = df.na.fill(Map("raw_text" -> "")).as[(java.sql.Date, String)].rdd.cache()

    val kwDayCounts = base
      .flatMap { case (d, txt) =>
        bcKws.value
          .map(kw => ((kw, Option(d).map(_.toString).getOrElse("1970-01-01")), occCount(txt, kw)))
          .filter { case (_, c) => c > 0 }
      }
      .reduceByKey(_ + _)
      .map { case ((kw, day), cnt) => (kw, day, cnt) }
      .toDF("keyword","date","count")
      .orderBy("keyword","date")

    val withAny = base
      .map { case (_, txt) => (if (bcKws.value.exists(kw => containsKw(txt, kw))) 1L else 0L, 1L) }
      .reduce((a, b) => (a._1 + b._1, a._2 + b._2))

    val pctAny = if (withAny._2 == 0L) 0.0 else withAny._1.toDouble * 100.0 / withAny._2.toDouble

    val exactlyTwo = base
      .map { case (_, txt) => (bcKws.value.map(kw => if (containsKw(txt, kw)) 1 else 0).sum, 1L) }
      .map { case (hits, one) => (if (hits == 2) 1L else 0L, one) }
      .reduce((a, b) => (a._1 + b._1, a._2 + b._2))

    val pctExactlyTwo = if (exactlyTwo._2 == 0L) 0.0 else exactlyTwo._1.toDouble * 100.0 / exactlyTwo._2.toDouble

    val agg = base
      .map { case (_, txt) => val wc = wordCount(txt); (wc.toLong, wc.toLong * wc.toLong, 1L) }
      .reduce((a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3))

    val (sumW, sumW2, n) = agg
    val avgLen = if (n == 0L) 0.0 else sumW.toDouble / n.toDouble
    val variance = if (n == 0L) 0.0 else (sumW2.toDouble / n.toDouble) - (avgLen * avgLen)
    val stdLen = math.sqrt(math.max(variance, 0.0))

    kwDayCounts.collect().foreach { r =>
      println(s"(${r.getString(0)}, ${r.getString(1)}, ${r.getInt(2)})")
    }
    println(f"percentage_at_least_one_keyword = $pctAny%.6f%%")
    println(f"percentage_exactly_two_keywords = $pctExactlyTwo%.6f%%")
    println(f"avg_tweet_length_words = $avgLen%.6f")
    println(f"stddev_tweet_length_words = $stdLen%.6f")

    outBase.foreach { baseOut =>
      kwDayCounts.repartition(1).write.mode("overwrite").option("header","true").csv(s"$baseOut/keyword_day_distribution")
      Seq((pctAny, pctExactlyTwo)).toDF("pct_at_least_one","pct_exactly_two").repartition(1).write.mode("overwrite").option("header","true").csv(s"$baseOut/percentages")
      Seq((avgLen, stdLen)).toDF("avg_len_words","stddev_len_words").repartition(1).write.mode("overwrite").option("header","true").csv(s"$baseOut/length_stats")
    }

    spark.stop()
  }
}
