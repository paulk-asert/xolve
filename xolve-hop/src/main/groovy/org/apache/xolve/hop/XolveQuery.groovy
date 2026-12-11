package org.apache.xolve.hop

import org.apache.hop.core.exception.HopException
import org.apache.hop.core.row.IRowMeta
import org.apache.hop.core.row.RowMeta
import org.apache.hop.pipeline.Pipeline
import org.apache.hop.pipeline.PipelineMeta
import org.apache.hop.pipeline.transform.BaseTransform
import org.apache.hop.pipeline.transform.TransformMeta
import org.apache.xolve.Query
import org.apache.xolve.sql.XolveSql

import groovy.transform.CompileStatic

import java.util.function.Consumer

/** Runs the transform's query once, putting each result row on the output; see {@link XolveQueryMeta}. */
@CompileStatic
class XolveQuery extends BaseTransform<XolveQueryMeta, XolveQueryData> {
    /** the operator profile of the last run, for tests and the log */
    List<String> profile

    XolveQuery(TransformMeta transformMeta, XolveQueryMeta meta, XolveQueryData data, int copyNr,
               PipelineMeta pipelineMeta, Pipeline pipeline) {
        super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline)
    }

    @Override
    boolean processRow() throws HopException {
        String sql = resolve(meta.sql)
        XolveSql.Plan plan
        try {
            plan = meta.session(this).plan(sql)
        } catch (Exception e) {
            throw new HopException("Xolve can't run this: ${e.message}", e)
        }
        IRowMeta out = new RowMeta()
        meta.getFields(out, transformName, null, null, this, metadataProvider)
        def backend = Query.backend(resolve(meta.backend ?: 'auto'))
        profile = XolveSql.run(plan, backend, { Object[] r ->
            Object[] row = new Object[r.length]
            for (int i = 0; i < r.length; i++) row[i] = XolveQueryMeta.hopValue(r[i])
            putRow(out, row)
        } as Consumer<Object[]>)
        if (detailed) profile.each { String line -> logDetailed(line) }
        setOutputDone()
        false
    }
}
