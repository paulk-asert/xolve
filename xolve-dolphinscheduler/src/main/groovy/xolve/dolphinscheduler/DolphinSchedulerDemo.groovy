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
package xolve.dolphinscheduler

import groovy.json.JsonOutput
import groovy.json.JsonSlurper

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets

/**
 * The fraud-scoring workflow in Apache DolphinScheduler, defined and run through its REST API:
 * three Shell tasks (generate, score, report), each a Xolve job in its own Java 21 JVM, passing
 * paths and numbers on as DolphinScheduler output parameters. Expects a DolphinScheduler 3.4
 * standalone server whose containers see the job's jars at /opt/xolve/lib, a Java 21 at /opt/jdk21
 * and a writable /data/xolve (see DESIGN.md section 5r for the docker run line).
 * Usage: DolphinSchedulerDemo [url=http://127.0.0.1:12345] [rows=250000] [files=4]
 */
class DolphinSchedulerDemo {
    static final String JAVA = "/opt/jdk21/bin/java --add-opens=java.base/java.nio=ALL-UNNAMED --enable-native-access=ALL-UNNAMED " +
            "--enable-preview -Darrow.allocation.manager.type=Unsafe -cp '/opt/xolve/lib/*' xolve.dolphinscheduler.FraudJob"

    final String base
    final HttpClient http = HttpClient.newHttpClient()
    String session

    DolphinSchedulerDemo(String url) { this.base = url + '/dolphinscheduler' }

    private static String form(Map<String, ?> params) {
        params.findAll { it.value != null }.collect { k, v ->
            URLEncoder.encode(k, StandardCharsets.UTF_8) + '=' + URLEncoder.encode(v.toString(), StandardCharsets.UTF_8)
        }.join('&')
    }

    /** calls the API; returns the response's data, or fails with its message */
    def api(String method, String path, Map<String, ?> params = [:]) {
        String query = form(params)
        def builder = HttpRequest.newBuilder()
        if (method == 'GET' || method == 'DELETE') {
            builder.uri(URI.create(base + path + (query ? '?' + query : ''))).method(method, HttpRequest.BodyPublishers.noBody())
        } else {
            builder.uri(URI.create(base + path)).header('Content-Type', 'application/x-www-form-urlencoded')
                    .method(method, HttpRequest.BodyPublishers.ofString(query))
        }
        if (session) builder.header('sessionId', session)
        def response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString())
        def json = new JsonSlurper().parseText(response.body())
        if (json.code != 0) throw new IllegalStateException("$method $path: ${json.code} ${json.msg}")
        json.data
    }

    void login(String user = 'admin', String password = 'dolphinscheduler123') {
        session = api('POST', '/login', [userName: user, userPassword: password]).sessionId
    }

    long project(String name) {
        def found = api('GET', '/projects', [searchVal: name, pageNo: 1, pageSize: 10]).totalList.find { it.name == name }
        found ? found.code as long : api('POST', '/projects', [projectName: name, description: 'Xolve jobs']).code as long
    }

    /**
     * A Shell task: it reads the upstream tasks' output parameters it names in inputs (declared IN:
     * DolphinScheduler 3.4 substitutes only declared parameters into the script) and publishes outputs
     * (OUT), which the script sets by printing ${setValue(name=value)}.
     */
    static Map shell(long code, String name, String script, List<String> inputs, List<String> outputs) {
        def params = inputs.collect { [prop: it, direct: 'IN', type: 'VARCHAR', value: ''] } +
                outputs.collect { [prop: it, direct: 'OUT', type: 'VARCHAR', value: ''] }
        [code: code, name: name, description: '', taskType: 'SHELL',
         taskParams: [localParams: params, rawScript: script, resourceList: []],
         flag: 'YES', taskPriority: 'MEDIUM', workerGroup: 'default', failRetryTimes: 0, failRetryInterval: 1,
         timeoutFlag: 'CLOSE', timeout: 0, delayTime: 0, environmentCode: -1, taskExecuteType: 'BATCH', cpuQuota: -1, memoryMax: -1]
    }

    /** defines (or redefines) the workflow; returns its code */
    long define(long project, String name, int rows, int files, String data = 'transactions') {
        def existing = api('GET', "/projects/$project/workflow-definition/list", [:]).find { it.workflowDefinition?.name == name }
        if (existing) {
            long old = existing.workflowDefinition.code as long
            api('POST', "/projects/$project/workflow-definition/$old/release", [name: name, releaseState: 'OFFLINE'])
            api('DELETE', "/projects/$project/workflow-definition/$old")
        }
        List<Long> codes = api('GET', "/projects/$project/task-definition/gen-task-codes", [genNum: 3]).collect { it as long }
        def tasks = [
                shell(codes[0], 'generate', "$JAVA generate /data/xolve/$data $rows $files", [], ['transactions', 'rows']),
                shell(codes[1], 'score', "$JAVA score \${transactions} /data/xolve/scores/run-\$(date +%s)/scores.json",
                        ['transactions'], ['scores', 'expected_frauds']),
                shell(codes[2], 'report', "$JAVA report \${transactions} \${scores}", ['transactions', 'scores'], ['labelled_frauds']),
        ]
        def relations = [[0L, codes[0]], [codes[0], codes[1]], [codes[1], codes[2]]].collect { List<Long> p ->
            [name: '', preTaskCode: p[0], preTaskVersion: 0, postTaskCode: p[1], postTaskVersion: 0, conditionType: 'NONE', conditionParams: [:]]
        }
        def locations = codes.withIndex().collect { long c, int i -> [taskCode: c, x: 100 + 260 * i, y: 100] }
        long code = api('POST', "/projects/$project/workflow-definition", [
                name: name, description: 'Xolve: fraud scoring and analytics in one fused query',
                taskDefinitionJson: JsonOutput.toJson(tasks), taskRelationJson: JsonOutput.toJson(relations),
                locations: JsonOutput.toJson(locations), executionType: 'SERIAL_WAIT']).code as long
        api('POST', "/projects/$project/workflow-definition/$code/release", [name: name, releaseState: 'ONLINE'])
        code
    }

    /** starts the workflow and waits; returns [state, [task: [state, duration, log lines]]] */
    List run(long project, long workflow, long timeoutSeconds = 600) {
        api('POST', "/projects/$project/executors/start-workflow-instance", [
                workflowDefinitionCode: workflow, scheduleTime: '', failureStrategy: 'END', warningType: 'NONE',
                workflowInstancePriority: 'MEDIUM', workerGroup: 'default', tenantCode: 'default', execType: 'START_PROCESS'])
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000
        def instance = null
        while (System.currentTimeMillis() < deadline) {
            instance = api('GET', "/projects/$project/workflow-instances", [pageNo: 1, pageSize: 10])
                    .totalList.find { it.workflowDefinitionCode as long == workflow }
            if (instance && !(instance.state in ['SUBMITTED_SUCCESS', 'RUNNING_EXECUTION', 'SERIAL_WAIT', 'READY_PAUSE', 'READY_STOP', 'WAIT_TO_RUN'])) break
            Thread.sleep(2000)
        }
        Map<String, List> tasks = [:]
        def list = api('GET', "/projects/$project/workflow-instances/${instance.id}/tasks", [:]).taskList
        list.sort { it.id }.each { t ->
            def log = api('GET', '/log/detail', [taskInstanceId: t.id, skipLineNum: 0, limit: 2000])
            // the API gives times to the second
            def fmt = java.time.format.DateTimeFormatter.ofPattern('yyyy-MM-dd HH:mm:ss')
            long seconds = t.startTime && t.endTime ? java.time.Duration.between(java.time.LocalDateTime.parse((String) t.startTime, fmt),
                    java.time.LocalDateTime.parse((String) t.endTime, fmt)).seconds : -1
            tasks[(String) t.name] = [t.state, "${seconds} s".toString(), (log?.message ?: '').readLines()]
        }
        [instance.state, tasks]
    }

    /** the job's own output in a task log: what the JVM printed, without DolphinScheduler's lines */
    static List<String> jobLines(List<String> log) {
        log.findResults { String l ->
            // the job's own output: DolphinScheduler logs it as "<date> <time> INFO  -  -> <line>"
            def m = l =~ /^\S+ \S+ INFO\s+-\s+-> ?(.*)$/
            m.matches() ? m.group(1) : null
        }.findAll { !it.startsWith('SLF4J') && !it.startsWith('WARNING') }
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        def ds = new DolphinSchedulerDemo((String) (opts.url ?: 'http://127.0.0.1:12345'))
        ds.login()
        long project = ds.project('xolve')
        long workflow = ds.define(project, 'fraud-scoring', (opts.rows ?: '250000') as int, (opts.files ?: '4') as int)
        println "DolphinScheduler: project xolve ($project), workflow fraud-scoring ($workflow), released; running..."
        def (state, tasks) = ds.run(project, workflow)
        println "workflow: $state"
        ((Map<String, List>) tasks).each { String name, List t ->
            println "\n== $name: ${t[0]} in ${t[1]}"
            // a failed task: its whole log, DolphinScheduler's lines included
            (t[0] == 'SUCCESS' ? jobLines((List<String>) t[2]) : (List<String>) t[2]).each { println "   $it" }
        }
        if (state != 'SUCCESS') System.exit(1)
    }
}
