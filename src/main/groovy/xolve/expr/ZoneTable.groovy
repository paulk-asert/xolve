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

    /** the years a kernel looks up in one step: {@link Index} */
    private static final long FROM = LocalDateTime.of(1900, 1, 1, 0, 0).toEpochSecond(ZoneOffset.UTC) * TimeFn.SECOND,
                              UNTIL = LocalDateTime.of(2100, 1, 1, 0, 0).toEpochSecond(ZoneOffset.UTC) * TimeFn.SECOND

    /**
     * Where in a list of changes a time of the years people mostly have is, without a search: the years are cut
     * into stretches of 2^shift microseconds, none with more than one change in it, and each has the number of
     * changes before it. The time is after that many, or one more.
     */
    @CompileStatic
    static final class Index {
        final long base = FROM
        final int shift
        /** per stretch, the changes before it; empty if the zone's changes are too close together */
        final int[] before

        Index(long[] changes) {
            for (int s = 41; s >= 36; s--) {                // 25 days, down to 19 hours
                int[] counts = cut(changes, s)
                if (counts != null) { shift = s; before = counts; return }
            }
            shift = 0
            before = new int[0]
        }

        private static int[] cut(long[] changes, int shift) {
            int[] counts = new int[(int) ((UNTIL - FROM) >> shift)]
            int i = 0
            for (int b = 0; b < counts.length; b++) {
                long start = FROM + ((long) b << shift), end = start + (1L << shift)
                while (i < changes.length && changes[i] <= start) i++
                counts[b] = i
                if (i + 1 < changes.length && changes[i + 1] < end) return null
            }
            counts
        }
    }

    private final Map<String, Index> indexes = new java.util.concurrent.ConcurrentHashMap<>()

    Index index(String which) { indexes.computeIfAbsent(which) { String w -> new Index(w == 'at' ? at : localAt) } }

    /**
     * For one kernel: the offsets; or the changes (or the dates and times of them), with their index before
     * them. A copy of its own, since queries that share a buffer wait for each other on a device.
     */
    LongArray array(String which) {
        if (which == 'offsets') return LongArray.fromArray(offsets)
        long[] changes = which == 'at' ? at : localAt
        int[] before = index(which).before
        long[] all = new long[before.length + changes.length]
        for (int i = 0; i < before.length; i++) all[i] = before[i]
        System.arraycopy(changes, 0, all, before.length, changes.length)
        LongArray.fromArray(all)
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
