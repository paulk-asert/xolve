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
package xolve.ossie

import groovy.transform.CompileStatic
import org.yaml.snakeyaml.LoaderOptions
import org.yaml.snakeyaml.Yaml
import org.yaml.snakeyaml.constructor.SafeConstructor

import java.nio.file.Files
import java.nio.file.Path

/**
 * An Apache Ossie (incubating) semantic model: datasets with fields and metrics, the relationships
 * between them, and the model's own metrics. Every portable expression is parsed, and its names
 * resolved, when the model is read. Names are held normalized ({@link Expression}).
 */
@CompileStatic
class OssieModel {
    /** the one version read: the format is still changing, with no release yet */
    static final String VERSION = '0.3.0.dev0'

    @CompileStatic
    static class Member {
        String name
        /** null when the model only has expressions in other dialects */
        Expression expression
        Map<String, Object> yaml
    }

    @CompileStatic
    static class Dataset {
        String name, source
        Map<String, Object> yaml
        final Map<String, Member> fields = new LinkedHashMap<>(), metrics = new LinkedHashMap<>()
    }

    /** a relationship, in a direction where each row matches at most one */
    @CompileStatic
    static class Step {
        String relationship, from, to
        List<String> fromFields, toFields
    }

    String name
    Map<String, Object> yaml
    final Map<String, Dataset> datasets = new LinkedHashMap<>()
    final Map<String, Member> metrics = new LinkedHashMap<>()
    final List<Step> steps = []

    static OssieModel load(Path file) { parse(Files.readString(file)) }

    static OssieModel parse(String text) {
        def options = new LoaderOptions()
        options.allowDuplicateKeys = false
        def yaml = new Yaml(new SafeConstructor(options)).load(text)
        if (!(yaml instanceof Map)) throw new IllegalArgumentException('not an Ossie model')
        new OssieModel((Map<String, Object>) yaml)
    }

    OssieModel(Map<String, Object> yaml) {
        this.yaml = yaml
        if (yaml.version != VERSION) throw new IllegalArgumentException("Ossie version ${yaml.version}: this reads $VERSION".toString())
        name = required(yaml, 'name', 'the model')
        maps(yaml.datasets).each { Map<String, Object> d ->
            def set = new Dataset(name: key(d, 'a dataset'), source: required(d, 'source', 'a dataset'), yaml: d)
            put(datasets, set.name, set, 'dataset')
            maps(d.fields).each { put(set.fields, key(it, 'a field'), member(it), "field of ${set.name}") }
            maps(d.metrics).each { Map<String, Object> m ->
                String n = key(m, 'a metric')
                if (set.fields.containsKey(n)) throw new IllegalArgumentException("${set.name}.$n is both a field and a metric".toString())
                put(set.metrics, n, member(m), "metric of ${set.name}")
            }
        }
        if (!datasets) throw new IllegalArgumentException('the model has no datasets')
        maps(yaml.metrics).each { put(metrics, key(it, 'a metric'), member(it), 'metric') }
        maps(yaml.relationships).each { relationship(it) }
        check()
    }

    private static List<Map<String, Object>> maps(Object list) { list == null ? [] : (List<Map<String, Object>>) list }

    private static String required(Map<String, Object> m, String key, String of) {
        if (!(m[key] instanceof String)) throw new IllegalArgumentException("$of has no $key".toString())
        (String) m[key]
    }

    private static String key(Map<String, Object> m, String what) { identifier(required(m, 'name', what)) }

    private static String identifier(String name) {
        def parts = Expression.reference(name)
        if (parts == null || parts.size() != 1) throw new IllegalArgumentException("not an identifier: $name".toString())
        parts[0]
    }

    private static <T> void put(Map<String, T> into, String name, T value, String what) {
        if (into.put(name, value) != null) throw new IllegalArgumentException("two of the same name: $what $name".toString())
    }

    private static Member member(Map<String, Object> m) {
        def e = m.expression
        if (!(e instanceof Map)) throw new IllegalArgumentException("${m.name} has no expression".toString())
        def sql = ((Map<String, Object>) e).sql
        if (sql == null && !((Map<String, Object>) e).nonportable_dialects) throw new IllegalArgumentException("${m.name} has no expression".toString())
        new Member(name: (String) m.name, expression: sql == null ? null : new Expression(sql.toString()), yaml: m)
    }

    private void relationship(Map<String, Object> r) {
        String n = required(r, 'name', 'a relationship')
        String from = identifier(required(r, 'from', n)), to = identifier(required(r, 'to', n))
        List<String> fromFields = ((List<String>) r.from_columns).collect { identifier(it) }, toFields = ((List<String>) r.to_columns).collect { identifier(it) }
        [[from, fromFields], [to, toFields]].each { List end ->
            def set = datasets[(String) end[0]]
            if (set == null) throw new IllegalArgumentException("relationship $n: no dataset ${end[0]}".toString())
            ((List<String>) end[1]).each { if (!set.fields.containsKey(it)) throw new IllegalArgumentException("relationship $n: no field ${set.name}.$it".toString()) }
        }
        if (!fromFields || fromFields.size() != toFields.size()) throw new IllegalArgumentException("relationship $n: its two sides don't have the same number of fields".toString())
        String cardinality = r.cardinality ?: 'ManyToOne'
        if (!(cardinality in ['ManyToOne', 'OneToMany', 'OneToOne'])) throw new IllegalArgumentException("relationship $n: cardinality $cardinality".toString())
        if (from == to) return                                  // a self-relationship is in no path
        if (cardinality != 'OneToMany') steps << new Step(relationship: n, from: from, to: to, fromFields: fromFields, toFields: toFields)
        if (cardinality != 'ManyToOne') steps << new Step(relationship: n, from: to, to: from, fromFields: toFields, toFields: fromFields)
    }

    /** every name in a metric resolves, and no field has an aggregate (core specification, Name Resolution) */
    private void check() {
        datasets.values().each { Dataset d ->
            d.fields.values().findAll { it.expression != null }.each { Member f ->
                if (f.expression.aggregates || f.expression.windows) throw new IllegalArgumentException("field ${d.name}.${f.name} isn't a value of one row: ${f.expression.text}".toString())
            }
            d.metrics.values().findAll { it.expression != null }.each { Member m ->
                m.expression.references.each { List<String> ref ->
                    if (!(ref.size() == 1 && d.fields.containsKey(ref[0])) && !(ref.size() == 2 && isSource(d, ref))) unresolved("${d.name}.${m.name}", ref)
                }
            }
        }
        metrics.values().findAll { it.expression != null }.each { Member m ->
            def aggs = m.expression.aggregates.findAll { Expression.name(it) == 'AGG' }.collect { Expression.references(it) }
            aggs.each { if (it.size() != 1 || resolveMetric(it[0]) == null || it[0].size() != 2) throw new IllegalArgumentException("metric ${m.name}: AGG takes one dataset.metric".toString()) }
            def measured = aggs.collect { it[0] }
            m.expression.references.each { List<String> ref ->
                if (resolveField(ref) == null && !(ref in measured)) unresolved(m.name, ref)
            }
        }
    }

    private static void unresolved(String metric, List<String> ref) {
        throw new IllegalArgumentException("metric $metric: ${ref.join('.')} isn't a field it can use".toString())
    }

    /** source.column, in a metric of a dataset with no field of that name */
    static boolean isSource(Dataset d, List<String> ref) { ref.size() == 2 && ref[0] == 'SOURCE' && !d.fields.containsKey('SOURCE') }

    Member resolveField(List<String> ref) { ref.size() == 2 ? datasets[ref[0]]?.fields?.get(ref[1]) : null }

    Member resolveMetric(List<String> ref) {
        ref.size() == 1 ? metrics[ref[0]] : ref.size() == 2 ? datasets[ref[0]]?.metrics?.get(ref[1]) : null
    }

    /** the paths from a dataset to another: steps in turn, through no dataset twice (section 4) */
    List<List<Step>> paths(String from, String to, Set<String> seen = [] as Set) {
        if (from == to) return [(List<Step>) []]
        List<List<Step>> out = []
        steps.findAll { it.from == from && !(it.to in seen) }.each { Step s ->
            paths(s.to, to, seen + from).each { List<Step> rest -> out << ([s] + rest) }
        }
        out
    }
}
