package org.apache.xolve.spark

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarRule, FileSourceScanExec, FilterExec, LeafExecNode, ProjectExec, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.vectorized.ColumnarBatch

import scala.jdk.CollectionConverters._

/**
 * Xolve under Spark SQL, the way Gluten puts Velox and Comet puts DataFusion there:
 * {{{
 *   spark.sql.extensions=org.apache.xolve.spark.XolveSparkExtensions
 *   spark.xolve.backend=gpu|cpu   spark.xolve.minCost=40   spark.xolve.scan=true   spark.xolve.batchSize=65536
 * }}}
 * Before Spark inserts its row/columnar transitions, Project and Filter nodes are replaced when
 * Xolve can reproduce Spark's result; otherwise the plan is left alone and the reason logged:
 *  - directly over a local, unpartitioned Parquet scan: [[XolveScanExec]], which scans the files
 *    itself, into device-visible Arrow buffers, and runs the kernel on them in place
 *  - over any other columnar child: [[XolveCalcExec]], which stages Spark's vectors
 */
class XolveSparkExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectColumnar(session => XolveColumnarRule(session))
}

case class XolveColumnarRule(session: SparkSession) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = XolveOverrides(session)
}

case class XolveOverrides(session: SparkSession) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    val conf = session.conf
    if (!conf.get("spark.xolve.enabled", "true").toBoolean) return plan
    val ansi = conf.get("spark.sql.ansi.enabled", "true").toBoolean
    val backend = conf.get("spark.xolve.backend", "gpu")
    val minCost = conf.get("spark.xolve.minCost", "40").toInt
    val takeScans = conf.get("spark.xolve.scan", "true").toBoolean
    val batchSize = conf.get("spark.xolve.batchSize", "65536").toInt

    def replace(node: SparkPlan, projectList: Seq[NamedExpression], condition: Option[Expression], child: SparkPlan): SparkPlan = {
      val d = XolvePlanning.decide(projectList.asJava, condition.orNull, child.output.asJava, ansi, backend, minCost)
      if (d.isAccepted) XolveCalcExec(node.output, d.getTranslation, d.getBackend, child) else node
    }

    def scanProblem(s: FileSourceScanExec): String =
      if (!takeScans) "spark.xolve.scan=false"
      else if (!s.relation.fileFormat.isInstanceOf[ParquetFileFormat]) s"${s.relation.fileFormat} is not Parquet"
      else if (s.relation.partitionSchema.nonEmpty) "partitioned table"
      else if (s.bucketedScan) "bucketed scan"
      else null

    def replaceScan(node: SparkPlan, projectList: Seq[NamedExpression], condition: Option[Expression], s: FileSourceScanExec): SparkPlan = {
      val problem = scanProblem(s)
      val files = if (problem == null) s.relation.location.inputFiles.toSeq.sorted else Seq.empty[String]
      val d = XolvePlanning.decideScan(projectList.asJava, condition.orNull, s.output.asJava, ansi, backend, minCost,
        files.asJava, problem)
      if (d.isAccepted && d.isScan)
        XolveScanExec(node.output, d.getTranslation, d.getBackend, d.getFiles.asScala.toSeq, d.getColumns.asScala.toSeq, batchSize)
      else if (d.isAccepted) XolveCalcExec(node.output, d.getTranslation, d.getBackend, s)
      else node
    }

    // A Project over a Project, with the lower one's expressions substituted into the upper's: what
    // Catalyst's CollapseProject declines when the lower expressions are expensive and used more than
    // once (Spark would evaluate them again for every use). Xolve's kernel generator eliminates common
    // subexpressions, so one fused stage costs nothing extra; a model over features is the example.
    def collapse(upper: Seq[NamedExpression], lower: Seq[NamedExpression]): Seq[NamedExpression] = {
      val aliases = lower.collect { case a: Alias => a.toAttribute.exprId -> a.child }.toMap
      upper.map {
        case a: Attribute if aliases.contains(a.exprId) => Alias(aliases(a.exprId), a.name)(exprId = a.exprId)
        case e => e.transform { case a: Attribute if aliases.contains(a.exprId) => aliases(a.exprId) }.asInstanceOf[NamedExpression]
      }
    }

    // top-down, so a Project over a Filter becomes one fused node rather than two; if Xolve refuses a
    // collapsed Project over a Project, the node is left as it is and the patterns below it still apply
    plan.transformDown {
      case p @ ProjectExec(upper, ProjectExec(lower, FilterExec(cond, s: FileSourceScanExec))) => replaceScan(p, collapse(upper, lower), Some(cond), s)
      case p @ ProjectExec(upper, ProjectExec(lower, s: FileSourceScanExec)) => replaceScan(p, collapse(upper, lower), None, s)
      case p @ ProjectExec(upper, ProjectExec(lower, FilterExec(cond, child))) if child.supportsColumnar => replace(p, collapse(upper, lower), Some(cond), child)
      case p @ ProjectExec(upper, ProjectExec(lower, child)) if child.supportsColumnar && !child.isInstanceOf[XolveCalcExec] => replace(p, collapse(upper, lower), None, child)
      case p @ ProjectExec(list, FilterExec(cond, s: FileSourceScanExec)) => replaceScan(p, list, Some(cond), s)
      case f @ FilterExec(cond, s: FileSourceScanExec) => replaceScan(f, s.output, Some(cond), s)
      case p @ ProjectExec(list, s: FileSourceScanExec) => replaceScan(p, list, None, s)
      case p @ ProjectExec(list, FilterExec(cond, child)) if child.supportsColumnar => replace(p, list, Some(cond), child)
      case f @ FilterExec(cond, child) if child.supportsColumnar => replace(f, child.output, Some(cond), child)
      case p @ ProjectExec(list, child) if child.supportsColumnar && !child.isInstanceOf[XolveCalcExec] => replace(p, list, None, child)
    }
  }
}

/**
 * Scan, filter and project in one node: Xolve's ParquetScan decodes each partition's files into
 * buffers that Arrow and TornadoVM share, one kernel runs on them in place, and Spark reads the
 * results as ArrowColumnVectors over the same memory. One Spark partition per file.
 */
case class XolveScanExec(output: Seq[Attribute], translation: SparkTranslator.Translation, backend: String,
                         files: Seq[String], columns: Seq[String], batchSize: Int) extends LeafExecNode {

  override def supportsColumnar: Boolean = true

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("XolveScanExec is columnar only")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val t = translation
    val b = backend
    val cols = columns
    val size = batchSize
    sparkContext.parallelize(files, math.max(1, files.size)).mapPartitions { part =>
      val fs = part.toList
      if (fs.isEmpty) Iterator.empty
      else {
        val it = new XolveBatchIterator(fs.asJava, cols.asJava, t, b, size)
        Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => it.close()))
        it.asScala
      }
    }
  }

  override def simpleString(maxFields: Int): String =
    s"XolveScan[$backend] ${files.size} Parquet file(s) [${columns.mkString(", ")}] $translation"
}

/** A columnar Project/Filter evaluated by one Xolve kernel, on the GPU through TornadoVM or on the CPU. */
case class XolveCalcExec(output: Seq[Attribute], translation: SparkTranslator.Translation, backend: String, child: SparkPlan)
    extends UnaryExecNode {

  override def supportsColumnar: Boolean = true

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("XolveCalcExec is columnar only")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val t = translation
    val b = backend
    child.executeColumnar().mapPartitions { batches =>
      val it = new XolveBatchIterator(batches.asJava, t, b)
      Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => it.close()))
      it.asScala
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): XolveCalcExec = copy(child = newChild)

  override def simpleString(maxFields: Int): String = s"XolveCalc[$backend] $translation"
}
