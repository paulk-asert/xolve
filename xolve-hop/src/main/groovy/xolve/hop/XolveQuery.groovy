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
package xolve.hop

import org.apache.hop.core.exception.HopException
import org.apache.hop.core.row.IRowMeta
import org.apache.hop.core.row.RowMeta
import org.apache.hop.pipeline.Pipeline
import org.apache.hop.pipeline.PipelineMeta
import org.apache.hop.pipeline.transform.BaseTransform
import org.apache.hop.pipeline.transform.TransformMeta
import xolve.Query
import xolve.sql.XolveSql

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
            for (int i = 0; i < r.length; i++) row[i] = XolveQueryMeta.hopValue(r[i], plan.types[i])
            putRow(out, row)
        } as Consumer<Object[]>)
        if (detailed) profile.each { String line -> logDetailed(line) }
        setOutputDone()
        false
    }
}
