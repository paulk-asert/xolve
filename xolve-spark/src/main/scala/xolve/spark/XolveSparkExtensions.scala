/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.spark

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Ascending, Attribute, AttributeSet, Expression, IsNotNull, JoinedRow, NamedExpression, Predicate, SortOrder, UnsafeProjection}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{BinaryExecNode, ColumnarRule, ColumnarToRowExec, InputAdapter, WholeStageCodegenExec, FileSourceScanExec, FilterExec, LeafExecNode, ProjectExec, SortExec, SparkPlan, TakeOrderedAndProjectExec, UnaryExecNode}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, XolveBroadcastRows}
import org.apache.spark.sql.execution.aggregate.{HashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateMode, Complete, Final, MaxMinByK, Partial}
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.{Inner, InnerLike, LeftSemi}
import org.apache.spark.sql.catalyst.plans.physical.{Distribution, Partitioning, SinglePartition, UnknownPartitioning}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.vectorized.ColumnarBatch

import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

/**
 * Xolve under Spark SQL, the way Gluten puts Velox and Comet puts DataFusion there:
 * {{{
 *   spark.sql.extensions=xolve.spark.XolveSparkExtensions
 *   spark.xolve.backend=gpu|cpu   spark.xolve.minCost=40   spark.xolve.scan=true   spark.xolve.batchSize=65536
 *   spark.xolve.partialAgg=true   spark.xolve.allowDrift=false   spark.xolve.flushTiny=false   spark.xolve.topK=true   spark.xolve.nearest=true
 * }}}
 * Before Spark inserts its row/columnar transitions, Project and Filter nodes are replaced when
 * Xolve can reproduce Spark's result; otherwise the plan is left alone and the reason logged:
 *  - directly over a local, unpartitioned Parquet scan: [[XolveScanExec]], which scans the files
 *    itself, into device-visible Arrow buffers, and runs the kernel on them in place
 *  - over any other columnar child: [[XolveCalcExec]], which stages Spark's vectors
 *  - a partial aggregate directly over either: [[XolvePartialAggExec]], which aggregates the kernel's
 *    results in place, so one row per group crosses into Spark rather than every row
 *    (`spark.xolve.partialAgg=true`, the default)
 *  - Spark's ORDER BY ... LIMIT directly over either: [[XolveTopKExec]] under it, which passes on
 *    only the rows that can be among the best k (`spark.xolve.topK=true`, the default)
 *  - Spark 4.3's nearest-by join on a vector similarity, its queries broadcast: [[XolveNearestExec]]
 *    in place of the cross join, the sort and the partial aggregate (`spark.xolve.nearest=true`, the default)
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
    val allowDrift = conf.get("spark.xolve.allowDrift", "false").toBoolean

    def replace(node: SparkPlan, projectList: Seq[NamedExpression], condition: Option[Expression], child: SparkPlan, backend: String): SparkPlan = {
      val d = XolvePlanning.decide(projectList.asJava, condition.orNull, child.output.asJava, ansi, backend, minCost, allowDrift)
      if (d.isAccepted) XolveCalcExec(node.output, d.getTranslation, d.getBackend, child, rowEval(d.getTranslation, projectList, condition, child)) else node
    }

    // with vector inputs or DECIMAL arithmetic, Spark's own expressions for what the kernel can't take (XolveRowEval)
    def rowEval(t: SparkTranslator.Translation, projectList: Seq[NamedExpression], condition: Option[Expression],
                child: SparkPlan): Option[XolveRowEval] =
      if (t.getVectorDims.isEmpty && !t.isExact) None
      else {
        val computed = projectList.zipWithIndex.collect {
          case (e, j) if t.getPassthrough.get(j) < 0 => e match { case a: Alias => a.child; case x => x }
        }
        Some(XolveRowEval(condition, computed, child.output))
      }

    def scanProblem(s: FileSourceScanExec): String =
      if (!takeScans) "spark.xolve.scan=false"
      else if (!s.relation.fileFormat.isInstanceOf[ParquetFileFormat]) s"${s.relation.fileFormat} is not Parquet"
      else if (s.relation.partitionSchema.nonEmpty) "partitioned table"
      else if (s.bucketedScan) "bucketed scan"
      else null

    def replaceScan(node: SparkPlan, projectList: Seq[NamedExpression], condition: Option[Expression], s: FileSourceScanExec, backend: String): SparkPlan = {
      val problem = scanProblem(s)
      val files = if (problem == null) s.relation.location.inputFiles.toSeq.sorted else Seq.empty[String]
      val d = XolvePlanning.decideScan(projectList.asJava, condition.orNull, s.output.asJava, ansi, backend, minCost,
        files.asJava, problem, allowDrift)
      if (d.isAccepted && d.isScan)
        XolveScanExec(node.output, d.getTranslation, d.getBackend, d.getFiles.asScala.toSeq, d.getColumns.asScala.toSeq, batchSize)
      else if (d.isAccepted) XolveCalcExec(node.output, d.getTranslation, d.getBackend, s, rowEval(d.getTranslation, projectList, condition, s))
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

    // a broadcast hash join whose streamed side is columnar (Spark's scan, or one Xolve took over)
    // Spark infers IS NOT NULL on an inner or semi join's keys; Xolve's join never matches a NULL key,
    // so such a filter (and nothing else) between the join and a columnar child can go
    def notNullOnly(cond: Expression, keys: Seq[Expression]): Boolean = cond match {
      case And(l, r) => notNullOnly(l, keys) && notNullOnly(r, keys)
      case IsNotNull(a: Attribute) => keys.exists { case k: Attribute => k.exprId == a.exprId; case _ => false }
      case _ => false
    }
    def peel(side: SparkPlan, keys: Seq[Expression], join: BroadcastHashJoinExec): SparkPlan = side match {
      case FilterExec(cond, child) if child.supportsColumnar && (join.joinType == Inner || join.joinType == LeftSemi) &&
        notNullOnly(cond, keys) => child
      case other => other
    }

    def replaceJoin(j: BroadcastHashJoinExec): SparkPlan = {
      val buildRight = j.buildSide == BuildRight
      val (streamedKeys, buildKeys) = if (buildRight) (j.leftKeys, j.rightKeys) else (j.rightKeys, j.leftKeys)
      val (streamed, build) = if (buildRight) (peel(j.left, streamedKeys, j), j.right) else (peel(j.right, streamedKeys, j), j.left)
      val (left, right) = if (buildRight) (streamed, build) else (build, streamed)
      val spec = SparkJoin.decideAndLog(j.joinType.toString, buildRight, streamedKeys.asJava, buildKeys.asJava,
        j.condition.isDefined, j.isNullAwareAntiJoin, streamed.supportsColumnar,
        streamed.output.asJava, build.output.asJava, j.output.asJava)
      if (spec == null) j
      else XolveJoinExec(j.output, spec, backend, left, right, buildRight, j.requiredChildDistribution, streamed.outputPartitioning)
    }

    def calcRuleOn(backend: String): PartialFunction[SparkPlan, SparkPlan] = {
      case p @ ProjectExec(upper, ProjectExec(lower, FilterExec(cond, s: FileSourceScanExec))) => replaceScan(p, collapse(upper, lower), Some(cond), s, backend)
      case p @ ProjectExec(upper, ProjectExec(lower, s: FileSourceScanExec)) => replaceScan(p, collapse(upper, lower), None, s, backend)
      case p @ ProjectExec(upper, ProjectExec(lower, FilterExec(cond, child))) if child.supportsColumnar => replace(p, collapse(upper, lower), Some(cond), child, backend)
      case p @ ProjectExec(upper, ProjectExec(lower, child)) if child.supportsColumnar && !child.isInstanceOf[XolveCalcExec] => replace(p, collapse(upper, lower), None, child, backend)
      case p @ ProjectExec(list, FilterExec(cond, s: FileSourceScanExec)) => replaceScan(p, list, Some(cond), s, backend)
      case f @ FilterExec(cond, s: FileSourceScanExec) => replaceScan(f, s.output, Some(cond), s, backend)
      case p @ ProjectExec(list, s: FileSourceScanExec) => replaceScan(p, list, None, s, backend)
      case p @ ProjectExec(list, FilterExec(cond, child)) if child.supportsColumnar => replace(p, list, Some(cond), child, backend)
      case f @ FilterExec(cond, child) if child.supportsColumnar => replace(f, child.output, Some(cond), child, backend)
      case p @ ProjectExec(list, child) if child.supportsColumnar && !child.isInstanceOf[XolveCalcExec] => replace(p, list, None, child, backend)
    }
    val calcRule = calcRuleOn(backend)

    // First, a partial aggregate (the HashAggregateExec below the shuffle) whose input Xolve can
    // compute: Spark evaluates the aggregate's inputs (SUM(price * qty)) and computed keys inside the
    // HashAggregateExec, so they go into a Project over its child, which the rule above makes one
    // Xolve node; the aggregate is then done on that node's results (XolvePartialAggExec). The
    // aggregate's expressions aren't rewritten: the node replaces it whole, with its output.
    def partial(h: HashAggregateExec): Boolean =
      h.aggregateExpressions.nonEmpty && h.aggregateExpressions.forall(_.mode == Partial) &&
        h.requiredChildDistributionExpressions.isEmpty && h.initialInputBufferOffset == 0
    // SELECT k, sum(x) FROM t GROUP BY k: nothing to compute below the aggregate, whose columns are read as they are
    def plain(columns: Seq[Expression], child: SparkPlan): Option[SparkPlan] = child match {
      case ProjectExec(list, below) if list.forall(_.isInstanceOf[Attribute]) => plain(columns, below)
      case c if c.supportsColumnar && columns.forall(_.isInstanceOf[Attribute]) =>
        val attributes = columns.map(_.asInstanceOf[Attribute])
        Option(SparkTranslator.plain(attributes.asJava, c.output.asJava)).map { t =>
          XolvePlanning.record(s"offload to cpu: $t (as it is, for the aggregate)")
          XolveCalcExec(attributes, t, "cpu", c)
        }
      case _ => None
    }
    def replaceAgg(h: HashAggregateExec): SparkPlan = {
      val keys = h.groupingExpressions.map { case a: Alias => a.child; case e => e }
      val values = h.aggregateExpressions.flatMap(_.aggregateFunction.children).filterNot(_.foldable)
      val inputs = (keys ++ values).foldLeft(Seq.empty[Expression])((acc, e) => if (acc.exists(_.semanticEquals(e))) acc else acc :+ e)
      val spec = SparkPartialAgg.decide(h.groupingExpressions.map(e => e: Expression).asJava, h.aggregateExpressions.asJava,
        h.output.asJava, inputs.asJava, ansi)
      if (spec == null) return h
      val list: Seq[NamedExpression] = inputs.zipWithIndex.map {
        case (a: Attribute, _) => a
        case (e, i) => Alias(e, s"_xolve_agg$i")()
      }
      def taken(p: SparkPlan): Boolean = p.isInstanceOf[XolveScanExec] || p.isInstanceOf[XolveCalcExec]
      val input = ProjectExec(list, h.child)
      val first = input.transformDown(calcRule)
      // too cheap for the GPU, or no GPU: still worth it on the CPU for the DECIMAL sums Spark is slow at
      val calc = if (taken(first) || !spec.isSlowInSpark) first
        else {
          XolvePlanning.record("...but Spark is slow at these DECIMAL sums: on the CPU then")
          input.transformDown(calcRuleOn("cpu")) match {
            case x if taken(x) => x
            case x => plain(inputs, h.child).getOrElse(x)
          }
        }
      calc match {
        case x if taken(x) =>
          XolvePlanning.record(s"partial aggregate in Xolve: $spec")
          XolvePartialAggExec(h.output, spec, x)
        case _ =>
          XolvePlanning.record("keep Spark's partial aggregate: Xolve doesn't run its input")
          h
      }
    }
    // Spark 4.3's nearest-by join (and MAX_BY(x, score, k) written over a cross join): the partial
    // aggregate, its sort and the join of every pair below it become one node. The node puts its rows
    // out a query at a time, in no order, so they are sorted as Spark's aggregate left them unless a
    // shuffle is next, which is the usual case
    def replaceNearest(h: SortAggregateExec): SparkPlan = {
      val input = h.child match { case SortExec(_, false, below, _) => below; case below => below }
      val (list, join) = input match {
        case ProjectExec(l, j: BroadcastNestedLoopJoinExec) => (l, j)
        case j: BroadcastNestedLoopJoinExec => (Nil, j)
        case other =>
          XolvePlanning.record(s"keep Spark's nearest k: its pairs come from ${other.nodeName}, not from a join with a broadcast side")
          return h
      }
      val aliases = list.collect { case a: Alias => a.exprId -> a.child }.toMap
      def below(e: Expression): Expression = e.transformUp { case a: Attribute if aliases.contains(a.exprId) => aliases(a.exprId) }
      val (queries, rows) = if (join.buildSide == BuildRight) (join.right, join.left) else (join.left, join.right)
      val problem =
        if (!join.joinType.isInstanceOf[InnerLike]) s"a ${join.joinType} join"
        else if (join.condition.isDefined) s"a join on ${join.condition.get.sql}"
        else null
      val d = SparkNearest.decide(h.groupingExpressions.map { case a: Alias => below(a.child); case e => below(e) }.asJava,
        h.aggregateExpressions.map(e => below(e).asInstanceOf[AggregateExpression]).asJava,
        h.output.asJava, queries.output.asJava, rows.output.asJava, problem)
      if (d == null) h
      else SortExec(h.groupingExpressions.map(g => SortOrder(g.toAttribute, Ascending)), global = false,
        XolveNearestExec(h.output, d.getSpec, d.getQueryColumns.asScala.toSeq, d.getValue, d.getScore, queries, rows,
          if (join.buildSide == BuildRight) join.requiredChildDistribution.reverse else join.requiredChildDistribution))
    }
    // with one partition there is no shuffle, and Spark makes one aggregate of the two (Complete): the
    // final half of it goes back over Xolve's node
    def replaceComplete(h: SortAggregateExec): SparkPlan = {
      val keys = h.groupingExpressions.map(_.toAttribute)
      val buffers = h.aggregateExpressions.flatMap(_.aggregateFunction.inputAggBufferAttributes)
      replaceNearest(h.copy(requiredChildDistributionExpressions = None, aggregateExpressions = h.aggregateExpressions.map(_.copy(mode = Partial)),
        aggregateAttributes = buffers, resultExpressions = keys ++ buffers)) match {
        case _: SortAggregateExec => h
        case below => h.copy(groupingExpressions = keys, aggregateExpressions = h.aggregateExpressions.map(_.copy(mode = Final)),
          initialInputBufferOffset = keys.length, child = below)
      }
    }
    def nearestBy(h: SortAggregateExec, mode: AggregateMode): Boolean = h.initialInputBufferOffset == 0 &&
      h.aggregateExpressions.forall(_.mode == mode) && h.aggregateExpressions.exists(_.aggregateFunction.isInstanceOf[MaxMinByK])
    val nearest = if (!conf.get("spark.xolve.nearest", "true").toBoolean) plan
      else plan.transformUp {
        case h: SortAggregateExec if nearestBy(h, Partial) => replaceNearest(h)
        case h: SortAggregateExec if nearestBy(h, Complete) => replaceComplete(h)
      }.transformUp {
        case e: ShuffleExchangeLike => e.child match {
          case SortExec(_, false, x: XolveNearestExec, _) => e.withNewChildren(Seq(x))
          case _ => e
        }
      }
    val aggs = if (!conf.get("spark.xolve.partialAgg", "true").toBoolean) nearest
      else nearest.transformUp { case h: HashAggregateExec if partial(h) => replaceAgg(h) }

    // then Project and Filter, top-down, so a Project over a Filter becomes one fused node rather
    // than two; if Xolve refuses a collapsed Project over a Project, the node is left as it is and
    // the patterns below it still apply
    val topK = conf.get("spark.xolve.topK", "true").toBoolean
    // before that, ORDER BY <expression> LIMIT with the expression not selected: Spark evaluates it
    // inside its own node, so it goes into a Project below, with the columns still needed, which the
    // rule above makes one Xolve node; Spark's node then orders by the column
    def replaceSortKey(t: TakeOrderedAndProjectExec): SparkPlan = {
      val expression = t.sortOrder.head.child
      val needed = AttributeSet(t.projectList ++ t.sortOrder.filterNot(_.child.semanticEquals(expression)))
      val key = Alias(expression, "_xolve_sort_key")()
      ProjectExec(t.child.output.filter(needed.contains) :+ key, t.child).transformDown(calcRule) match {
        case x @ (_: XolveScanExec | _: XolveCalcExec) =>
          val order = t.sortOrder.map(o => if (o.child.semanticEquals(expression)) o.copy(child = key.toAttribute, sameOrderExpressions = Nil) else o)
          val spec = SparkTopK.decide(order.asJava, t.limit, x.output.asJava)
          if (spec == null) t else t.copy(sortOrder = order, child = XolveTopKExec(spec, x))
        case _ => t
      }
    }
    val keyed = if (!topK) aggs
      else aggs.transformUp {
        case t: TakeOrderedAndProjectExec if t.sortOrder.nonEmpty && !t.sortOrder.head.child.isInstanceOf[Attribute] &&
          t.sortOrder.head.child.deterministic => replaceSortKey(t)
      }
    val computed = keyed.transformDown(calcRule)
    // then ORDER BY ... LIMIT over what Xolve computes: Spark's node stays, and fewer rows reach it
    val calcs = if (!topK) computed
      else computed.transformUp {
        case t @ TakeOrderedAndProjectExec(limit, order, _, x @ (_: XolveScanExec | _: XolveCalcExec), _) =>
          val spec = SparkTopK.decide(order.asJava, limit, x.output.asJava)
          if (spec == null) t else t.copy(child = XolveTopKExec(spec, x))
      }
    // then joins, bottom-up: their streamed sides are what the pass above left
    if (!conf.get("spark.xolve.joins", "true").toBoolean) calcs
    else calcs.transformUp { case j: BroadcastHashJoinExec => replaceJoin(j) }
  }
}

/**
 * Spark's broadcast hash join on Xolve: Spark's broadcast relation becomes Xolve's join table on
 * each executor, and each partition of the streamed side is joined by Xolve, the probe in kernels
 * ([[SparkJoin]]). The broadcast exchange, its reuse and AQE's stages stay Spark's.
 */
case class XolveJoinExec(output: Seq[Attribute], spec: SparkJoin.Spec, backend: String, left: SparkPlan, right: SparkPlan,
                         buildRight: Boolean, required: Seq[Distribution], streamedPartitioning: Partitioning)
    extends BinaryExecNode {

  override def supportsColumnar: Boolean = true

  override def requiredChildDistribution: Seq[Distribution] = required

  override def outputPartitioning: Partitioning = streamedPartitioning

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("XolveJoinExec is columnar only")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val (streamed, build) = if (buildRight) (left, right) else (right, left)
    val broadcast = build.executeBroadcast[Any]()
    val types = build.output.map(_.dataType)
    val s = spec
    val b = backend
    streamed.executeColumnar().mapPartitions { batches =>
      val table = SparkJoin.table(broadcast.value, s, () => XolveBroadcastRows.columns(broadcast.value, types, v => SparkJoin.value(v)))
      val it = new SparkJoin.Partition(batches.asJava, table, s, b)
      Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => it.close()))
      it.asScala
    }
  }

  override protected def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): XolveJoinExec =
    copy(left = newLeft, right = newRight)

  override def simpleString(maxFields: Int): String = s"XolveJoin[$backend] $spec"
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

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = executeWith(it => it.asScala)

  /** each partition's files through an iterator, consumed by `f` (batches out, or a partial aggregate's rows) */
  def executeWith[T: ClassTag](f: XolveBatchIterator => Iterator[T]): RDD[T] = {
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
        f(it)
      }
    }
  }

  override def simpleString(maxFields: Int): String =
    s"XolveScan[$backend] ${files.size} Parquet file(s) [${columns.mkString(", ")}] $translation"
}

/**
 * Spark's own evaluation of a Project/Filter's condition and computed columns, row by row, for the
 * rows whose vectors Xolve's kernel can't take (another length, a NULL element): Spark decides them
 * and raises its errors for them. Not an expression itself, so the plan's expressions are unchanged.
 */
case class XolveRowEval(condition: Option[Expression], computed: Seq[Expression], input: Seq[Attribute]) {
  /** for one partition: Spark's predicate and projection are not thread-safe */
  def evaluator(partition: Int): XolveBatchIterator.RowFallback = {
    val predicate = condition.map { c => val p = Predicate.create(c, input); p.initialize(partition); p }
    val projection = UnsafeProjection.create(computed, input)
    projection.initialize(partition)
    new XolveBatchIterator.RowFallback {
      override def select(row: InternalRow): Boolean = predicate.forall(_.eval(row))
      override def compute(row: InternalRow): InternalRow = projection(row)
    }
  }
}

/** A columnar Project/Filter evaluated by one Xolve kernel, on the GPU through TornadoVM or on the CPU. */
case class XolveCalcExec(output: Seq[Attribute], translation: SparkTranslator.Translation, backend: String, child: SparkPlan,
                         rowEval: Option[XolveRowEval] = None)
    extends UnaryExecNode {

  override def supportsColumnar: Boolean = true

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("XolveCalcExec is columnar only")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = executeWith(it => it.asScala)

  /** each partition of the child through an iterator, consumed by `f` */
  def executeWith[T: ClassTag](f: XolveBatchIterator => Iterator[T]): RDD[T] = {
    val t = translation
    val b = backend
    val re = rowEval
    child.executeColumnar().mapPartitions { batches =>
      val fallback = re.map(_.evaluator(Option(TaskContext.get()).map(_.partitionId()).getOrElse(0))).orNull
      val it = new XolveBatchIterator(batches.asJava, t, b, fallback)
      Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => it.close()))
      f(it)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): XolveCalcExec = copy(child = newChild)

  // for Spark's comparison of plans, so that it computes a repeated subquery once: the translation says
  // what the node does, and Spark's form of the same expressions has ids of its own in each repeat
  override protected def doCanonicalize(): SparkPlan = super.doCanonicalize().asInstanceOf[XolveCalcExec].copy(rowEval = None)

  override def simpleString(maxFields: Int): String = s"XolveCalc[$backend] $translation"
}

/**
 * Under Spark's ORDER BY ... LIMIT: a Xolve node's batches, less the rows that can't be among the
 * best k ([[SparkTopK]]). Spark's TakeOrderedAndProject above still orders the rest and takes its k.
 */
case class XolveTopKExec(spec: SparkTopK, child: SparkPlan) extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def supportsColumnar: Boolean = true

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("XolveTopKExec is columnar only")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val s = spec
    child match {
      case scan: XolveScanExec => scan.executeWith(it => it.best(s).asScala)
      case calc: XolveCalcExec => calc.executeWith(it => it.best(s).asScala)
      case other => throw new IllegalStateException(s"XolveTopK over ${other.nodeName}")
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): XolveTopKExec = copy(child = newChild)

  override def simpleString(maxFields: Int): String = s"XolveTopK $spec"
}

/**
 * Spark's partial aggregate over a Xolve node ([[XolveScanExec]] or [[XolveCalcExec]]), done by the
 * node's iterator as the kernel's results come out ([[SparkPartialAgg]]): one row per group per task
 * goes to the shuffle, with the buffers Spark's own partial aggregate would have computed.
 */
case class XolvePartialAggExec(output: Seq[Attribute], spec: SparkPartialAgg, child: SparkPlan) extends UnaryExecNode {

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override protected def doExecute(): RDD[InternalRow] = {
    val s = spec
    engine(child) match {
      case scan: XolveScanExec => scan.executeWith(it => it.aggregate(s).asScala)
      case calc: XolveCalcExec => calc.executeWith(it => it.aggregate(s).asScala)
      case other => throw new IllegalStateException(s"XolvePartialAgg over ${other.nodeName}")
    }
  }

  // Spark puts a columnar-to-row transition (in a codegen stage) between this row node and Xolve's
  // columnar one; it is never run, since the aggregate reads the kernel's results itself
  private def engine(p: SparkPlan): SparkPlan = p match {
    case w: WholeStageCodegenExec => engine(w.child)
    case c: ColumnarToRowExec => engine(c.child)
    case i: InputAdapter => engine(i.child)
    case other => other
  }

  override protected def withNewChildInternal(newChild: SparkPlan): XolvePartialAggExec = copy(child = newChild)

  override def simpleString(maxFields: Int): String = s"XolvePartialAgg $spec"
}

/**
 * The k nearest rows to each of a broadcast table's vectors ([[SparkNearest]]), in place of Spark's
 * cross join, sort and partial aggregate: each row of the streamed side is scored against every
 * query as it is read, and one row per query goes on, in the layout of Spark's own partial aggregate.
 */
case class XolveNearestExec(output: Seq[Attribute], spec: SparkNearest, queryColumns: Seq[Expression], value: Expression,
                            score: Expression, left: SparkPlan, right: SparkPlan, required: Seq[Distribution]) extends BinaryExecNode {

  override def requiredChildDistribution: Seq[Distribution] = required

  // the streamed side's partitions, though not its columns
  override def outputPartitioning: Partitioning = right.outputPartitioning match {
    case SinglePartition => SinglePartition
    case p => UnknownPartitioning(p.numPartitions)
  }

  override protected def doExecute(): RDD[InternalRow] = {
    val broadcast = left.executeBroadcast[Array[InternalRow]]()
    val s = spec
    val eval = XolveNearestEval(queryColumns, value, score, left.output, right.output, output.map(_.dataType))
    columnar(right) match {
      case Some(c) => c.executeColumnar().mapPartitionsWithIndex { (i, batches) =>
        s.overBatches(batches.asJava, broadcast.value, eval.evaluator(i)).asScala
      }
      case None => right.execute().mapPartitionsWithIndex { (i, rows) =>
        s.overRows(rows.asJava, broadcast.value, eval.evaluator(i)).asScala
      }
    }
  }

  // Spark puts a columnar-to-row transition between this row node and a columnar child: the batches
  // are read instead, since few of their rows are ever needed as rows
  private def columnar(p: SparkPlan): Option[SparkPlan] = p match {
    case w: WholeStageCodegenExec => w.child match { case c: ColumnarToRowExec => columnar(c); case _ => None }
    case c: ColumnarToRowExec => c.child match { case i: InputAdapter => Some(i.child); case other => Some(other) }
    case _ => None
  }

  override protected def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): XolveNearestExec =
    copy(left = newLeft, right = newRight)

  override def simpleString(maxFields: Int): String = s"XolveNearest[cpu] $spec"
}

/** Spark's evaluation of what [[XolveNearestExec]] leaves to it: the queries' columns, the rows kept, odd pairs */
case class XolveNearestEval(queryColumns: Seq[Expression], value: Expression, score: Expression,
                            queries: Seq[Attribute], rows: Seq[Attribute], outputTypes: Seq[DataType]) {
  def evaluator(partition: Int): SparkNearest.Evaluator = {
    def projection(list: Seq[Expression], input: Seq[Attribute]): UnsafeProjection = {
      val p = UnsafeProjection.create(list, input)
      p.initialize(partition)
      p
    }
    val ofQuery = projection(queryColumns, queries)
    val ofRow = projection(Seq(value), rows)
    lazy val ofPair = projection(Seq(score), queries ++ rows)
    val toOutput = UnsafeProjection.create(outputTypes.toArray)
    val types = queryColumns.map(_.dataType).toArray
    val valueType = value.dataType
    val pair = new JoinedRow
    new SparkNearest.Evaluator {
      override def queryColumns(query: InternalRow): InternalRow = ofQuery(query)
      override def queryTypes(): Array[DataType] = types
      override def value(row: InternalRow): AnyRef = {
        val r = ofRow(row).copy()
        if (r.isNullAt(0)) null else r.get(0, valueType)
      }
      override def score(query: InternalRow, row: InternalRow): java.lang.Float = {
        val r = ofPair(pair(query, row))
        if (r.isNullAt(0)) null else r.getFloat(0)
      }
      override def output(row: InternalRow): InternalRow = toOutput(row)
    }
  }
}
