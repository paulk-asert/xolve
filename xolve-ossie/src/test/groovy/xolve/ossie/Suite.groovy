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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import xolve.io.ParquetFiles

import java.nio.file.Files
import java.nio.file.Path

/** Ossie's wide table compliance suite (src/test/resources/ossie/wide_table, its own files): its data, models and scripts. */
class Suite {
    static final Path ROOT = Path.of(Suite.getResource('/ossie/wide_table/README.md').toURI()).parent

    /** one script: a query, and the rows or the error it must give */
    static class Case {
        String name, model, error
        Map<String, Object> query
        List<String> columns
        List<List<String>> rows
        /** whether it asks for the JSON result binding, and what that must be */
        boolean asJson
        Map<String, Object> json
    }

    static List<Case> cases() {
        ROOT.toFile().listFiles().findAll { it.name.endsWith('.ost') }.sort { it.name }.collect { File f ->
            String text = f.text
            assert text.count('\nexecuteLower(') + text.count('\nexecuteJson(') == 1: f.name
            def call = text =~ /(?s)\nexecute(?:Lower|Json)\("\w+", (\{.*?\n\})\);\n(.*)/
            assert call.find(): f.name
            String after = call.group(2)
            def error = after =~ /(?m)^> error: (\w+)/
            def c = new Case(name: f.name - '.ost', model: (text =~ /modelFile\("\w+", "(.*?)"\)/)[0][1], query: new JsonSlurper().parseText(call.group(1)), asJson: text.contains('\nexecuteJson('))
            if (error.find()) {
                c.error = error.group(1)
            } else if (c.asJson) {
                c.json = new JsonSlurper().parseText((after =~ /(?s)> \{_\|(.*?)\|_} : string/)[0][1]) as Map<String, Object>
            } else {
                def lines = after.readLines().findAll { it.startsWith('|') && it.endsWith('|') }.collect { it[1..-2].split(/\|/, -1)*.trim() }
                c.columns = lines[0]
                c.rows = lines.drop(1)
            }
            c
        }
    }

    /** the tables of a fixture's SQL, as Parquet files by qualified name */
    static Map<String, Path> tables(Path sql, Path dir) {
        String text = Files.readString(sql).readLines().findAll { !it.startsWith('--') }.join('\n')
        Map<String, Path> out = [:]
        (text =~ /(?s)CREATE TABLE ([\w.]+) \((.*?)\n\);/).each { List<String> t ->
            def columns = t[2].readLines()*.trim().findAll().collect { it.split(/\s+/) }
            String schema = columns.collect { String[] c ->
                "${c.join(' ').contains('NOT NULL') ? 'required' : 'optional'} ${c[1].startsWith('VARCHAR') ? 'binary' : 'int32'} ${c[0]}${c[1].startsWith('VARCHAR') ? ' (UTF8)' : ''};"
            }.join(' ')
            def insert = text =~ /(?s)INSERT INTO ${java.util.regex.Pattern.quote(t[1])} VALUES\s*(.*?);/
            def rows = !insert.find() ? [] : (insert.group(1) =~ /\((.*?)\)/).collect { List<String> r ->
                def values = r[1].split(',')*.trim()
                [columns*.getAt(0), values].transpose().collectEntries { String c, String v -> [c, v == 'NULL' ? null : v.startsWith("'") ? v[1..-2] : v as int] }
            }
            out[t[1]] = ParquetFiles.write(dir.resolve("${t[1]}.parquet"), ParquetFiles.schema("message t { $schema }"), rows.iterator())
        }
        out
    }

    /** rows in any order, numbers by value (approximate ones to 2 places, as the suite writes them), an empty cell NULL */
    static boolean same(List<List<Object>> got, List<List<String>> expected) {
        def left = new ArrayList<List<String>>(expected)
        got.size() == expected.size() && got.every { List<Object> r ->
            int at = left.findIndexOf { List<String> e -> e.size() == r.size() && (0..<e.size()).every { int i -> cell(r[i], e[i]) } }
            if (at >= 0) left.remove(at)
            at >= 0
        }
    }

    /** what {@link XolveOssie#json} gives, as text and back, against what it must: columns in order, rows in any */
    static boolean sameJson(Map<String, Object> got, Map<String, Object> expected) {
        def given = new JsonSlurper().parseText(JsonOutput.toJson(got)) as Map<String, Object>
        def rows = { Map<String, Object> j -> j.rows.collect { Map<String, Object> r -> r.collectEntries { k, v -> [k, v instanceof Number ? v as double : v] } }.countBy { it } }
        given.keySet() == expected.keySet() && given.columns == expected.columns && rows(given) == rows(expected)
    }

    private static boolean cell(Object got, String expected) {
        if (got == null || expected == '') return got == null && expected == ''
        if (got instanceof Number) return expected.isNumber() && Math.abs((got as double) - (expected as double)) <= (expected.contains('.') ? 0.005d : 0d)
        got.toString() == (expected == '""' ? '' : expected)
    }
}
