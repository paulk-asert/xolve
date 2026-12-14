package xolve.expr

import groovy.transform.CompileStatic
import uk.ac.manchester.tornado.api.types.arrays.LongArray

import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import java.time.zone.ZoneOffsetTransition

/**
 * A time zone's clock, as two sorted lists a kernel can search: the moments it changed, and what it has been
 * ahead of UTC by between them, in microseconds. With them a TIMESTAMP WITH TIME ZONE, a moment, is shown as
 * the zone's date and time, and a date and time there is found as a moment. From the zone's first change to
 * the year 9999, by {@code java.time}'s rules; a date and time the clock skipped is moved on by as much, and
 * one it showed twice is the first of the two, as {@code java.time} and Spark have it.
 */
@CompileStatic
final class ZoneTable {
    private static final Map<String, ZoneTable> KNOWN = new java.util.concurrent.ConcurrentHashMap<>()
    private static final Instant END = LocalDateTime.of(10_000, 1, 1, 0, 0).toInstant(ZoneOffset.UTC)

    final String zone
    /** the moments the clock changed */
    final long[] at
    /** the dates and times, each the later one its clock showed as it changed: from there on the new offset holds */
    final long[] localAt
    /** offsets[i] holds until at[i], and the last one after them all */
    final long[] offsets
    private LongArray[] arrays

    static ZoneTable of(String zone) { KNOWN.computeIfAbsent(zone) { String z -> new ZoneTable(z) } }

    private ZoneTable(String zone) {
        this.zone = zone
        def rules = ZoneId.of(zone).rules
        List<ZoneOffsetTransition> changes = []
        if (!rules.fixedOffset) {
            for (def t = rules.nextTransition(Instant.MIN.plusSeconds(1)); t != null && t.instant < END; t = rules.nextTransition(t.instant)) changes << t
        }
        int n = changes.size()
        at = new long[n]
        localAt = new long[n]
        offsets = new long[n + 1]
        offsets[0] = micros(n == 0 ? rules.getOffset(Instant.EPOCH) : changes[0].offsetBefore)
        for (int i = 0; i < n; i++) {
            at[i] = Math.multiplyExact(changes[i].toEpochSecond(), TimeFn.SECOND)
            offsets[i + 1] = micros(changes[i].offsetAfter)
            localAt[i] = at[i] + Math.max(offsets[i], offsets[i + 1])
            if (i > 0 && localAt[i] <= localAt[i - 1]) throw new UnsupportedOperationException("time zone $zone: two changes of its clock within a day of each other, at ${changes[i].dateTimeBefore}")
        }
    }

    private static long micros(ZoneOffset o) { o.totalSeconds * TimeFn.SECOND }

    /** whether its clock never changes */
    boolean isFixed() { at.length == 0 }

    /** how far ahead of UTC the clock is at a moment, or, {@code local}, at a date and time it shows */
    long offset(long micros, boolean local) {
        long[] from = local ? localAt : at
        int i = Arrays.binarySearch(from, micros)
        offsets[i >= 0 ? i + 1 : -i - 1]
    }

    long local(long moment) { moment + offset(moment, false) }

    long moment(long local) { local - offset(local, true) }

    /** the changes (or the dates and times of them), and the offsets, for kernels */
    LongArray array(String which) {
        if (arrays == null) synchronized (this) {
            if (arrays == null) arrays = [LongArray.fromArray(at), LongArray.fromArray(localAt), LongArray.fromArray(offsets)] as LongArray[]
        }
        arrays[which == 'at' ? 0 : which == 'localAt' ? 1 : 2]
    }

    /**
     * The moments at which the clock shows a date and time or a later one, as a filter on the column that holds
     * them: from one moment on, except where the clock went back over it.
     */
    Expr from(Expr moment, long local) {
        int i = Arrays.binarySearch(localAt, local)
        int next = i >= 0 ? i + 1 : -i - 1                  // the first change this is before the end of
        if (next < at.length && local >= at[next] + Math.min(offsets[next], offsets[next + 1])) {
            // skipped: the clock went past it in one step
            if (offsets[next + 1] > offsets[next]) return atLeast(moment, at[next])
            long first = local - offsets[next], second = local - offsets[next + 1]
            if (second == at[next]) return atLeast(moment, first)
            return new Logic('or', new Logic('and', atLeast(moment, first), new Cmp('<', moment, new Lit(at[next], 'long'))), atLeast(moment, second))
        }
        atLeast(moment, local - offsets[next])
    }

    /** the moments at which it shows an earlier one */
    Expr before(Expr moment, long local) { Simplifier.negate(from(moment, local)) }

    private static Expr atLeast(Expr moment, long v) { new Cmp('>=', moment, new Lit(v, 'long')) }

    String toString() { zone }
}
