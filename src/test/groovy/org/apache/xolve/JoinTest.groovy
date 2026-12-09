package org.apache.xolve

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.apache.xolve.exec.Backend
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.exec.TornadoBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.apache.xolve.ops.HashAggregate.*
import static org.junit.jupiter.api.Assertions.*

/**
 * Broadcast hash joins against a Groovy reference over the same rows: every join type, both
 * layouts of the build side (a dense key range as an array, sparse keys hashed), NULL keys and
 * NULL build values, fused into an aggregate and unfused, numeric and string build columns,
 * and build sides whose keys repeat (one-to-many).
 */
class JoinTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> orders, customers, flagged

    static final int ORDERS = 50_000

    @BeforeAll
    static void data() {
        def rnd = new Random(7)
        // customers 0..1999, except every 10th (so some orders match nothing); weight NULL for some
        customers = (0..<2000).findAll { it % 10 != 3 }.collect { int c ->
            [cust_id: c, tier: c % 4, weight: c % 17 == 0 ? null : (Object) (float) (c % 50 / 10f), name: "customer $c".toString()] as Map<String, Object>
        }
        // a few sparse account ids: hashed, not an array
        def ids = new LinkedHashSet<Integer>()
        while (ids.size() < 3000) ids << rnd.nextInt(1 << 30)
        flagged = ids.collect { int a -> [acct: a, risk: (float) (a % 100 / 100f)] as Map<String, Object> }
        def flaggedIds = ids.toList()
        orders = (0..<ORDERS).collect { int i ->
            [id: i, region: rnd.nextInt(8),
             cust: rnd.nextInt(25) == 0 ? null : (Object) rnd.nextInt(2100),      // NULL keys, and keys past the table
             acct: rnd.nextInt(4) == 0 ? (Object) flaggedIds[rnd.nextInt(flaggedIds.size())] : (Object) rnd.nextInt(1 << 30),
             amount: rnd.nextInt(30) == 0 ? null : (Object) (float) (rnd.nextInt(100_000) / 100f)] as Map<String, Object>
        }
        write(dir.resolve('orders.parquet'), '''message orders { required int32 id; required int32 region; optional int32 cust;
            required int32 acct; optional float amount; }''', orders)
        write(dir.resolve('customers.parquet'), '''message customers { required int32 cust_id; required int32 tier; optional float weight;
            required binary name (UTF8); }''', customers)
        write(dir.resolve('flagged.parquet'), 'message flagged { required int32 acct; required float risk; }', flagged)
    }

    static void write(Path path, String schema, List<Map<String, Object>> rows) {
        def type = MessageTypeParser.parseMessageType(schema)
        def factory = new SimpleGroupFactory(type)
        def writer = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration())
                .withType(type).withRowGroupSize(256 * 1024L).build()
        rows.each { Map<String, Object> r ->
            def g = factory.newGroup()
            r.each { String k, Object v ->
                if (v instanceof Integer) g.append(k, (int) v)
                else if (v instanceof Float) g.append(k, (float) v)
                else if (v instanceof Double) g.append(k, (double) v)
                else if (v != null) g.append(k, v.toString())
            }
            writer.write(g)
        }
        writer.close()
    }

    static Query ordersQ() { Query.parquet(dir.resolve('orders.parquet')).batchSize(4096) }

    static Query customersQ() { Query.parquet(dir.resolve('customers.parquet')) }

    static Map<Integer, Map<String, Object>> byKey(List<Map<String, Object>> rows, String key) {
        rows.collectEntries { [it[key], it] } as Map<Integer, Map<String, Object>>
    }

    static Backend backend() { new CpuBackend() }

    static void assertClose(Number expected, Number actual, String what) {
        if (expected == null || actual == null) { assertEquals(expected, actual, what); return }
        double e = expected.doubleValue(), a = actual.doubleValue()
        assertTrue(Math.abs(e - a) <= 1e-4 * Math.max(1d, Math.abs(e)), "$what: expected $e, got $a")
    }

    /** sum(amount * weight), count(*) per region over inner-joined orders with weight > 1 */
    static Map<Integer, List<Number>> expectedInner() {
        def cs = byKey(customers, 'cust_id')
        Map<Integer, List<Number>> out = [:]
        orders.each { o ->
            def c = cs[o.cust]
            if (c == null || c.weight == null || (float) c.weight <= 1f) return
            def acc = out.computeIfAbsent((Integer) o.region) { [0d, 0L] as List<Number> }
            if (o.amount != null) acc[0] = acc[0].doubleValue() + (float) o.amount * (float) c.weight
            acc[1] = acc[1].longValue() + 1
        }
        out
    }

    static Query innerQuery(boolean fuse) {
        def q = ordersQ().join(customersQ(), on: [cust: 'cust_id'], columns: ['weight'])
                .filter('weight > 1')
                .project(region: 'region', v: 'amount * weight')
                .aggregate(['region'], sum('v'), count())
        q.fuse = fuse
        q
    }

    static void checkInner(Result r, Map<Integer, List<Number>> expected) {
        assertEquals(expected.keySet(), r.rows.collect { it.region as Integer }.toSet())
        r.rows.each { row ->
            def e = expected[row.region as Integer]
            assertClose(e[0], (Number) row.sum_v, "sum for region ${row.region}")
            assertEquals(e[1].longValue(), ((Number) row.count).longValue(), "count for region ${row.region}")
        }
    }

    @Test
    void innerJoinFusesIntoTheAggregate() {
        def r = innerQuery(true).execute(backend())
        checkInner(r, expectedInner())
        assertTrue(r.profile[0].contains('FusedAggregate'), r.profile.join('\n'))
        assertTrue(r.profile[0].contains('customers[1800 rows, array]'), r.profile.join('\n'))
    }

    @Test
    void innerJoinUnfusedAgrees() {
        def r = innerQuery(false).execute(backend())
        checkInner(r, expectedInner())
        assertFalse(r.profile.any { it.contains('FusedAggregate') })
    }

    @Test
    void leftJoinRowsCarryNumericAndStringColumns() {
        def cs = byKey(customers, 'cust_id')
        def r = ordersQ().filter('id < 3000')
                .join(customersQ(), on: [cust: 'cust_id'], type: 'left', columns: [tier: 'tier', who: 'name'])
                .execute(backend())
        assertEquals(3000, r.rows.size())
        r.rows.each { row ->
            def c = cs[row.cust as Integer]
            assertEquals(c == null ? null : (Object) ((Integer) c.tier).floatValue(), row.tier, "tier of order ${row.id}")
            assertEquals(c?.name, row.who, "name of order ${row.id}")
        }
    }

    @Test
    void semiAndAntiJoinsSplitTheRows() {
        def cs = byKey(customers, 'cust_id')
        long matching = orders.count { cs.containsKey(it.cust) }
        def semi = ordersQ().join(customersQ(), on: [cust: 'cust_id'], type: 'semi').aggregate([], count()).execute(backend())
        def anti = ordersQ().join(customersQ(), on: [cust: 'cust_id'], type: 'anti').aggregate([], count()).execute(backend())
        assertEquals(matching, ((Number) semi.rows[0].count).longValue())
        // NOT EXISTS: orders with a NULL customer have no match, so the anti join keeps them
        assertEquals(ORDERS - matching, ((Number) anti.rows[0].count).longValue())
        assertTrue(orders.any { it.cust == null })
    }

    @Test
    void sparseKeysAreHashed() {
        def risk = byKey(flagged, 'acct')
        double expected = 0
        long n = 0
        orders.each { o ->
            def f = risk[o.acct]
            if (f != null && o.amount != null) { expected += (float) o.amount * (float) f.risk; n++ }
        }
        def r = ordersQ().join(Query.parquet(dir.resolve('flagged.parquet')), on: 'acct')
                .filter('amount != null')
                .project(x: 'amount * risk')
                .aggregate([], sum('x'), count())
                .execute(backend())
        assertTrue(r.profile[0].contains('flagged[3000 rows, hash'), r.profile.join('\n'))
        assertClose(expected, (Number) r.rows[0].sum_x, 'sum of amount * risk')
        assertEquals(n, ((Number) r.rows[0].count).longValue())
    }

    @Test
    void aBuildSideCanBeAQuery() {
        // each order with its customer's order count: the build side is an aggregate (COUNT is BIGINT, added on the host)
        def counts = orders.findAll { it.cust != null }.countBy { it.cust }
        def r = ordersQ().filter('id < 2000')
                .join(ordersQ().filter('cust != null').aggregate(['cust'], count('id', 'orders')), on: 'cust', columns: ['orders'])
                .execute(backend())
        def expected = orders.findAll { (Integer) it.id < 2000 && it.cust != null }
        assertEquals(expected.size(), r.rows.size())
        r.rows.each { assertEquals(counts[it.cust as Integer].longValue(), ((Number) it.orders).longValue(), "orders of customer ${it.cust}") }
    }

    @Test
    void joinedStringsGroupOnTheHost() {
        def cs = byKey(customers, 'cust_id')
        def expected = orders.findAll { cs[it.cust] != null && ((Integer) it.cust) < 40 }.countBy { cs[it.cust].name }
        def r = ordersQ().filter('cust < 40')
                .join(customersQ(), on: [cust: 'cust_id'], columns: ['name'])
                .aggregate(['name'], count())
                .execute(backend())
        assertEquals(expected, r.rows.collectEntries { [it.name, ((Number) it.count).intValue()] })
    }

    /** customers joined to their orders: each customer once per order, in small batches so a customer's orders span batches */
    static Query oneToMany(String type, Query build) {
        customersQ().batchSize(64).join(build, on: [cust_id: 'cust'], type: type, columns: [oid: 'id', amount: 'amount'])
    }

    @Test
    void oneToManyInnerJoinMultipliesRows() {
        // per tier: sum and count of the orders over 500 of customers in tiers 0 and 1
        Map<Integer, List<Number>> expected = [:]
        def cs = byKey(customers, 'cust_id')
        orders.each { o ->
            def c = cs[o.cust]
            if (c == null || (Integer) c.tier >= 2 || o.amount == null || (float) o.amount <= 500f) return
            def acc = expected.computeIfAbsent((Integer) c.tier) { [0d, 0L] as List<Number> }
            acc[0] = acc[0].doubleValue() + (float) o.amount
            acc[1] = acc[1].longValue() + 1
        }
        def r = oneToMany('inner', ordersQ())
                .filter('amount > 500 && tier < 2')
                .aggregate(['tier'], sum('amount'), count())
                .execute(backend())
        def plan = r.profile.join('\n')
        assertTrue(plan.contains('JoinExpand'), plan)
        assertTrue(plan.contains("orders[${orders.count { it.cust != null }} rows, ${orders.findAll { it.cust != null }*.cust.toSet().size()} keys"), plan)
        assertEquals(expected.keySet(), r.rows.collect { it.tier as Integer }.toSet())
        r.rows.each { row ->
            def e = expected[row.tier as Integer]
            assertClose(e[0], (Number) row.sum_amount, "sum for tier ${row.tier}")
            assertEquals(e[1].longValue(), ((Number) row.count).longValue(), "count for tier ${row.tier}")
        }
    }

    @Test
    void oneToManyLeftJoinKeepsCustomersWithoutOrders() {
        // the build side is a query: region 0's orders, so many customers have none
        def region0 = orders.findAll { it.region == 0 && it.cust != null }.groupBy { it.cust }
        def expected = customers.collectMany { c ->
            def os = region0[c.cust_id]
            os ? os.collect { o -> [c.cust_id, c.name, o.id, o.amount] } : [[c.cust_id, c.name, null, null]]
        }
        def r = oneToMany('left', ordersQ().filter('region == 0')).execute(backend())
        def actual = r.rows.collect { [it.cust_id as Integer, it.name, it.oid == null ? null : it.oid as Integer, it.amount] }
        def order = { List a, List b -> a[0] <=> b[0] ?: a[2] <=> b[2] } as Comparator<List>
        assertEquals(expected.sort(false, order), actual.sort(false, order))
        assertTrue(expected.any { it[2] == null } && expected.size() > customers.size())
    }

    @Test
    void semiAndAntiJoinsIgnoreRepeatedKeys() {
        def ordered = orders*.cust.toSet()
        long with = customers.count { ordered.contains(it.cust_id) }
        def semi = customersQ().join(ordersQ().filter('region == 0 && id < 5000'), on: [cust_id: 'cust'], type: 'semi').execute(backend())
        def anti = customersQ().join(ordersQ().filter('region == 0 && id < 5000'), on: [cust_id: 'cust'], type: 'anti').execute(backend())
        def few = orders.findAll { it.region == 0 && (Integer) it.id < 5000 }*.cust.toSet()
        assertEquals(customers.findAll { few.contains(it.cust_id) }*.cust_id, semi.rows*.cust_id)
        assertEquals(customers.findAll { !few.contains(it.cust_id) }*.cust_id, anti.rows*.cust_id)
        assertFalse(semi.profile.any { it.contains('JoinExpand') })
        assertTrue(with > 0)
    }

    @Test
    void aColumnOnBothSidesIsRefused() {
        def e = assertThrows(IllegalArgumentException) {
            ordersQ().join(ordersQ(), on: 'id', columns: ['amount']).execute(backend())
        }
        assertTrue(e.message.contains('on both sides'), e.message)
    }

    /** the same fused join on the device, through testJoinGpu: exactly the CPU's answers */
    static void main(String[] args) {
        def t = new JoinTest()
        dir = java.nio.file.Files.createTempDirectory('xolve-join')
        data()
        def gpu = new TornadoBackend(minCostForGpu: 0)
        ['inner': { innerQuery(true) },
         'hash' : { ordersQ().join(Query.parquet(dir.resolve('flagged.parquet')), on: 'acct').project(x: 'amount * risk').aggregate([], sum('x'), count()) },
         'one-to-many': { oneToMany('inner', ordersQ()).filter('amount > 500').project(tier: 'tier', x: 'amount * 2').aggregate(['tier'], sum('x'), count()) }].each { name, Closure<Query> q ->
            def cpu = q().execute(new CpuBackend())
            def dev = q().execute(gpu)
            println "$name: ${dev.profile[0]}"
            assert cpu.rows == dev.rows: "$name: CPU ${cpu.rows} but device ${dev.rows}"
            assert dev.profile.join('\n').contains('on tornado'): dev.profile.join('\n')
        }
        println 'joins on the device agree with the CPU exactly'
    }
}
