package org.apache.xolve

import groovy.transform.CompileStatic
import org.apache.xolve.ops.Operator

import java.nio.file.Path

/** What {@link Query#write} wrote: the files, the rows, how long it took, and the query's profile. */
@CompileStatic
class WriteResult {
    final List<Path> files
    final long rows
    final long nanos
    final List<String> profile = []

    WriteResult(List<Path> files, long rows, long nanos, Operator root) {
        this.files = files.asImmutable()
        this.rows = rows
        this.nanos = nanos
        collect(root, 0)
    }

    WriteResult(List<Path> files, long rows, long nanos, List<String> profile) {
        this.files = files.asImmutable()
        this.rows = rows
        this.nanos = nanos
        this.profile.addAll(profile)
    }

    private void collect(Operator op, int depth) {
        profile << ('  ' * depth) + op.stats.toString()
        op.children.each { collect(it, depth + 1) }
    }

    String toString() { String.format('%,d rows to %d file(s) in %.1f ms', rows, files.size(), nanos / 1e6d) }
}
