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
package xolve.iceberg

import groovy.transform.CompileStatic
import org.apache.iceberg.DeleteFile
import org.apache.iceberg.FileContent
import org.apache.iceberg.FileScanTask
import org.apache.iceberg.MetadataColumns
import org.apache.iceberg.Schema
import org.apache.iceberg.StructLike
import org.apache.iceberg.Table
import org.apache.iceberg.TableProperties
import org.apache.iceberg.data.BaseDeleteLoader
import org.apache.iceberg.data.DeleteFilter
import org.apache.iceberg.data.DeleteLoader
import org.apache.iceberg.data.IdentityPartitionConverters
import org.apache.iceberg.data.InternalRecordWrapper
import org.apache.iceberg.data.Record
import org.apache.iceberg.deletes.DeleteCounter
import org.apache.iceberg.formats.FormatModelRegistry
import org.apache.iceberg.io.InputFile
import org.apache.iceberg.mapping.NameMapping
import org.apache.iceberg.mapping.NameMappingParser
import org.apache.iceberg.types.TypeUtil
import org.apache.iceberg.types.Types
import org.apache.iceberg.util.PartitionUtil
import org.apache.iceberg.util.StructLikeSet
import xolve.io.FieldIdFormat
import xolve.sql.RexToXolve

import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.function.Function
import java.util.function.Supplier

/**
 * Rows deleted by value (Iceberg's equality deletes, as Flink's upserts write them: "the rows whose id is 7"), as the
 * positions they are at, which is what the scan leaves out ({@link FieldIdFormat#deletedRows}). When a table is planned,
 * the key columns, and no others, of each data file such deletes apply to are read by Iceberg's own reader, and its own
 * filter says which rows are meant: how NULLs, NaN and widened types compare is Iceberg's.
 * <p>
 * One is for one plan of a table: delete files usually apply to many data files, so what has been read is kept for the rest.
 */
@CompileStatic
class EqualityDeletes {
    private final Table table
    /** by the id of a field, the column it is or is in, of every schema the table has had: a key can have been dropped since */
    private final Map<Integer, Types.NestedField> columns = [:]
    private final NameMapping names
    /** a delete file's rows, and those of all that apply to a data file, by location */
    private final Map<String, Object> read = new ConcurrentHashMap<>()
    private final Map<Set<String>, StructLikeSet> sets = new ConcurrentHashMap<>()

    EqualityDeletes(Table table) {
        this.table = table
        table.schemas().values().toSorted { Schema s -> s.schemaId() }.each { Schema s -> add(s) }
        add(table.schema())                                  // a column's type is the one it has now
        String json = table.properties()[TableProperties.DEFAULT_NAME_MAPPING]
        names = json == null ? null : NameMappingParser.fromJson(json)
    }

    private void add(Schema s) {
        s.columns().each { Types.NestedField c -> TypeUtil.getProjectedIds(new Schema(c)).each { Integer id -> columns[id] = c } }
    }

    /** for each data file, the positions of its rows that its equality deletes name */
    Map<Path, BitSet> positions(Map<Path, FileScanTask> tasks) {
        def pool = Executors.newFixedThreadPool(Math.min(tasks.size(), Runtime.runtime.availableProcessors()))
        try {
            def found = tasks.collectEntries { Path f, FileScanTask t -> [f, pool.submit({ positions(t) } as Callable<BitSet>)] }
            return found.collectEntries { f, rows -> [f, ((java.util.concurrent.Future<BitSet>) rows).get()] } as Map<Path, BitSet>
        } catch (ExecutionException e) {
            throw e.cause
        } finally {
            pool.shutdownNow()
        }
    }

    private BitSet positions(FileScanTask task) {
        def file = task.file()
        def rows = new FieldIdFormat.Positions(file.location())
        def deletes = task.deletes().findAll { it.content() == FileContent.EQUALITY_DELETES }
        // a key inside a struct needs its column read whole: Iceberg's filter, left to add the fields it lacks, takes each for a column
        Set<Types.NestedField> keys = deletes.collectMany { DeleteFile d -> d.equalityFieldIds().collect { Integer id -> key(id) } } as LinkedHashSet<Types.NestedField>
        def filter = new Filter(file.location(), deletes, new Schema([MetadataColumns.ROW_POSITION] + keys.toList()))
        def reader = FormatModelRegistry.readBuilder(file.format(), Record, table.io().newInputFile(file))
                .project(filter.requiredSchema())
                .idToConstant(PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant))
                .reuseContainers()
        if (names != null) reader = reader.withNameMapping(names)
        reader.build().withCloseable { records ->
            filter.findEqualityDeleteRows(records).each { Record r -> rows.accept(filter.position(r)) }
        }
        rows.rows
    }

    private Types.NestedField key(Integer id) {
        def c = columns[id]
        if (c == null) throw new RexToXolve.Refused("${table.name()} has rows deleted by the value of field $id, which isn't one of its columns ")
        c
    }

    /** Iceberg's filter, asked for a row's position with the key columns */
    @CompileStatic
    private class Filter extends DeleteFilter<Record> {
        private final InternalRecordWrapper wrapper

        Filter(String file, List<DeleteFile> deletes, Schema read) {
            super(file, deletes, read, read, new DeleteCounter(), true)
            wrapper = new InternalRecordWrapper(requiredSchema().asStruct())
        }

        long position(Record r) { (Long) r.get(0) }                       // the first column asked for

        protected StructLike asStructLike(Record r) { wrapper.wrap(r) }

        protected InputFile getInputFile(String location) { table.io().newInputFile(location) }

        protected InputFile loadInputFile(DeleteFile d) { table.io().newInputFile(d) }

        protected DeleteLoader newDeleteLoader() { new Loader({ DeleteFile d -> loadInputFile(d) } as Function<DeleteFile, InputFile>) }
    }

    /** Iceberg's loader, which reads each delete file once and makes each set of them once */
    @CompileStatic
    private class Loader extends BaseDeleteLoader {
        Loader(Function<DeleteFile, InputFile> open) { super(open) }

        protected boolean canCache(long size) { true }

        protected <V> V getOrLoad(String key, Supplier<V> load, long size) { (V) read.computeIfAbsent(key) { load.get() } }

        StructLikeSet loadEqualityDeletes(Iterable<DeleteFile> deletes, Schema projection) {
            Set<String> key = deletes.collect { it.location() } as Set<String>
            sets.computeIfAbsent(key) { super.loadEqualityDeletes(deletes, projection) }
        }
    }
}
