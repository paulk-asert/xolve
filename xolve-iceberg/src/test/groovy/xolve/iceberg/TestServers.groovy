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

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.exceptions.AlreadyExistsException
import org.apache.iceberg.exceptions.NoSuchNamespaceException
import org.apache.iceberg.exceptions.NoSuchTableException
import org.apache.iceberg.inmemory.InMemoryCatalog
import org.apache.iceberg.rest.CatalogHandlers
import org.apache.iceberg.rest.RESTCatalogProperties
import org.apache.iceberg.rest.credentials.ImmutableCredential
import org.apache.iceberg.rest.requests.CreateNamespaceRequest
import org.apache.iceberg.rest.requests.CreateTableRequest
import org.apache.iceberg.rest.requests.UpdateTableRequest
import org.apache.iceberg.rest.responses.ConfigResponse
import org.apache.iceberg.rest.responses.LoadTableResponse

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

/** Servers in the test's own JVM, on localhost, with credentials they make up: nothing needs an account, or leaves the machine. */
class TestServers {
    /** a key for the objects under one prefix, until it expires */
    static class Key {
        String id, secret, token, prefix
        long expires
        /** whether it may write, as well as read */
        boolean writes = true
    }

    static HttpServer serve(Closure<?> handler) {
        def server = HttpServer.create(new InetSocketAddress(InetAddress.loopbackAddress, 0), 0)
        server.executor = Executors.newCachedThreadPool { Runnable r -> new Thread(r).tap { daemon = true } }
        server.createContext('/') { HttpExchange x ->
            try {
                handler.call(x)
            } catch (Throwable t) {
                t.printStackTrace()
                answer(x, 500, "$t".getBytes('UTF-8'))
            } finally {
                x.close()
            }
        }
        server.start()
        server
    }

    static void answer(HttpExchange x, int status, byte[] body = new byte[0], Map<String, String> headers = [:]) {
        headers.each { k, v -> x.responseHeaders.set(k, v) }
        if (x.requestMethod == 'HEAD' || status == 204) {
            x.sendResponseHeaders(status, -1)
            return
        }
        x.sendResponseHeaders(status, body.length ?: -1)
        if (body.length) x.responseBody.write(body)
    }

    static Map<String, String> query(HttpExchange x) {
        (x.requestURI.rawQuery ?: '').split('&').findAll { it }.collectEntries {
            def kv = it.split('=', 2)
            [URLDecoder.decode(kv[0], 'UTF-8'), kv.length > 1 ? URLDecoder.decode(kv[1], 'UTF-8') : '']
        }
    }

    /**
     * As much of S3 as reading and writing objects needs, the bucket in the path. Each request has to name a key it knows, with
     * the key's session token, before it expires, for an object the key is for. (The signature isn't worked out again.)
     */
    /** objects, and the keys that may read and write them */
    static abstract class Store implements Closeable {
        final Map<String, byte[]> objects = new ConcurrentHashMap<>()
        final Map<String, Key> keys = new ConcurrentHashMap<>()
        /** the key ids that read something, in order, and why requests were refused */
        final List<String> readWith = new CopyOnWriteArrayList<>(), refusals = new CopyOnWriteArrayList<>()
        protected final HttpServer server = serve(this.&handle)

        String getEndpoint() { "http://127.0.0.1:${server.address.port}" }

        /** the key a request comes with, by its id, or null */
        abstract String keyOf(HttpExchange x)

        abstract void handle(HttpExchange x)

        /** what a catalog says about the store, beside a key; and what it gives for the key */
        abstract Map<String, String> config(String location)

        abstract Map<String, String> settings(Key key)

        /** a new key for the objects under a prefix */
        Key key(int n, String prefix, long expires, boolean writes) {
            def key = new Key(id: "KEY$n", secret: "secret$n", token: "token$n", prefix: prefix, expires: expires, writes: writes)
            keys[key.id] = key
            key
        }

        protected String refusal(HttpExchange x, String object) {
            String id = keyOf(x)
            if (id == null) return 'no credentials'
            def key = keys[id]
            if (key == null) return "no key $id"
            if (System.currentTimeMillis() >= key.expires) return "$key.id has expired"
            if (!object.startsWith(key.prefix)) return "$key.id is for $key.prefix, not $object"
            x.requestMethod in ['GET', 'HEAD'] || key.writes ? null : "$key.id may only read"
        }

        /** a refusal answered, or false */
        protected boolean refused(HttpExchange x, String object) {
            String no = refusal(x, object)
            if (no == null) return false
            refusals << no
            answer(x, 403, "<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code><Message>$no</Message></Error>".getBytes('UTF-8'), ['Content-Type': 'application/xml'])
            true
        }

        /** an object read, all of it or the range asked for; false if there is none */
        protected boolean read(HttpExchange x, String object, Map<String, String> headers) {
            byte[] all = objects[object]
            if (all == null) return false
            readWith << keyOf(x)
            def range = (x.requestHeaders.getFirst('Range') ?: x.requestHeaders.getFirst('x-ms-range') ?: '') =~ /bytes=(\d+)-(\d*)/
            if (x.requestMethod == 'HEAD') {
                answer(x, 200, all, headers + ['Content-Length': "$all.length".toString()])
            } else if (range.find()) {
                int from = range.group(1) as int, to = range.group(2) ? Math.min(range.group(2) as int, all.length - 1) : all.length - 1
                answer(x, 206, Arrays.copyOfRange(all, from, to + 1), headers + ['Content-Range': "bytes $from-$to/$all.length".toString()])
            } else {
                answer(x, 200, all, headers)
            }
            true
        }

        void close() { server.stop(0) }
    }

    static class S3 extends Store {
        private final Map<String, Map<Integer, byte[]>> uploads = new ConcurrentHashMap<>()

        String keyOf(HttpExchange x) {
            def id = (x.requestHeaders.getFirst('Authorization') ?: '') =~ /Credential=([^\/]+)\//
            id.find() ? id.group(1) : null
        }

        protected String refusal(HttpExchange x, String object) {
            def key = keys[keyOf(x)]
            if (key != null && x.requestHeaders.getFirst('x-amz-security-token') != key.token) return "the token isn't $key.id's"
            super.refusal(x, object)
        }

        Map<String, String> config(String location) { ['s3.endpoint': endpoint, 's3.path-style-access': 'true', 'client.region': 'us-west-2'] }

        Map<String, String> settings(Key key) {
            ['s3.access-key-id': key.id, 's3.secret-access-key': key.secret, 's3.session-token': key.token, 's3.session-token-expires-at-ms': "$key.expires".toString()]
        }

        void handle(HttpExchange x) {
            String object = 's3:/' + x.requestURI.path
            def q = query(x)
            byte[] sent = x.requestBody.bytes
            if (refused(x, object)) return
            switch (x.requestMethod) {
                case 'PUT':
                    if (q.uploadId) uploads[q.uploadId][q.partNumber as int] = sent else objects[object] = sent
                    answer(x, 200, new byte[0], [ETag: '"1"'])
                    break
                case 'POST':
                    if (q.containsKey('uploads')) {
                        String id = UUID.randomUUID()
                        uploads[id] = new ConcurrentHashMap<>()
                        answer(x, 200, "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>$id</UploadId></InitiateMultipartUploadResult>".getBytes('UTF-8'))
                    } else {
                        def whole = new ByteArrayOutputStream()
                        uploads.remove(q.uploadId).sort { it.key }.each { whole.write(it.value) }
                        objects[object] = whole.toByteArray()
                        answer(x, 200, '<CompleteMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><ETag>"1"</ETag></CompleteMultipartUploadResult>'.getBytes('UTF-8'))
                    }
                    break
                case 'DELETE':
                    objects.remove(object)
                    answer(x, 204)
                    break
                default:
                    if (!read(x, object, [ETag: '"1"', 'Last-Modified': 'Tue, 15 Dec 2026 00:00:00 GMT', 'Accept-Ranges': 'bytes'])) {
                        answer(x, 404, '<?xml version="1.0"?><Error><Code>NoSuchKey</Code><Message>no such object</Message></Error>'.getBytes('UTF-8'))
                    }
            }
        }
    }

    /**
     * As much of Google Cloud Storage's JSON API as OpenDAL uses to read and write objects: a request has to come with a
     * token the store gave, as a catalog's downscoped one is, and the object has to be under the token's prefix.
     */
    static class Gcs extends Store {
        private final Map<String, ByteArrayOutputStream> resumable = new ConcurrentHashMap<>()
        final List<String> unknown = new CopyOnWriteArrayList<>()

        String keyOf(HttpExchange x) {
            def bearer = (x.requestHeaders.getFirst('Authorization') ?: '') =~ '^Bearer (.+)$'
            bearer.matches() ? keys.values().find { it.token == bearer.group(1) }?.id ?: "an unknown token" : null
        }

        Map<String, String> config(String location) { ['gcs.service.host': endpoint, 'gcs.project-id': 'test'] }

        Map<String, String> settings(Key key) { ['gcs.oauth2.token': key.token, 'gcs.oauth2.token-expires-at': "$key.expires".toString()] }

        private static String json(String bucket, String name, int size) {
            groovy.json.JsonOutput.toJson([kind: 'storage#object', bucket: bucket, name: name, size: "$size".toString(), etag: 'e1',
                                           updated: '2026-12-15T00:00:00.000Z', contentType: 'application/octet-stream', md5Hash: 'AAAAAAAAAAAAAAAAAAAAAA=='])
        }

        void handle(HttpExchange x) {
            String path = x.requestURI.rawPath
            def q = query(x)
            byte[] sent = x.requestBody.bytes
            def object = path =~ '^/storage/v1/b/([^/]+)/o/(.+)$'
            def upload = path =~ '^/upload/storage/v1/b/([^/]+)/o$'
            def list = path =~ '^/storage/v1/b/([^/]+)/o$'
            if (list.matches() && x.requestMethod == 'GET') {
                String bucket = list.group(1), prefix = q.prefix ?: ''
                if (refused(x, "gs://$bucket/$prefix")) return
                def items = objects.findAll { it.key.startsWith("gs://$bucket/$prefix") }.collect { k, v -> new groovy.json.JsonSlurper().parseText(json(bucket, k.substring("gs://$bucket/".length()), v.length)) }
                answer(x, 200, groovy.json.JsonOutput.toJson([kind: 'storage#objects', items: items]).getBytes('UTF-8'), ['Content-Type': 'application/json'])
            } else if (object.matches()) {
                String bucket = object.group(1), name = URLDecoder.decode(object.group(2), 'UTF-8')
                String at = "gs://$bucket/$name"
                if (refused(x, at)) return
                if (x.requestMethod == 'DELETE') {
                    objects.remove(at)
                    answer(x, 204)
                } else if (q.alt == 'media') {
                    if (!read(x, at, [ETag: 'e1'])) answer(x, 404, '{"error":{"code":404,"message":"no such object"}}'.getBytes('UTF-8'))
                } else {
                    byte[] all = objects[at]
                    if (all == null) answer(x, 404, '{"error":{"code":404,"message":"no such object"}}'.getBytes('UTF-8'))
                    else answer(x, 200, json(bucket, name, all.length).getBytes('UTF-8'), ['Content-Type': 'application/json'])
                }
            } else if (upload.matches()) {
                String bucket = upload.group(1)
                if (q.upload_id) {
                    // a chunk of a resumable upload: the last says the total
                    String name = q.name ?: resumable.keySet().find { it.startsWith(q.upload_id + ' ') }?.substring(q.upload_id.length() + 1)
                    String at = "gs://$bucket/$name"
                    if (refused(x, at)) return
                    def buffer = resumable["${q.upload_id} $name".toString()]
                    buffer.write(sent)
                    def range = x.requestHeaders.getFirst('Content-Range') ?: ''
                    if (range ==~ /bytes (\d+-\d+|\*)\/\d+/) {
                        objects[at] = buffer.toByteArray()
                        resumable.remove("${q.upload_id} $name".toString())
                        answer(x, 200, json(bucket, name, objects[at].length).getBytes('UTF-8'), ['Content-Type': 'application/json'])
                    } else {
                        answer(x, 308, new byte[0], [Range: "bytes=0-${buffer.size() - 1}".toString()])
                    }
                    return
                }
                String name = q.name
                if (name == null && q.uploadType == 'multipart') {
                    // metadata and media in one body
                    def text = new String(sent, 'ISO-8859-1')
                    name = (text =~ /"name"\s*:\s*"([^"]+)"/)[0][1]
                }
                String at = "gs://$bucket/$name"
                if (refused(x, at)) return
                if (q.uploadType == 'resumable') {
                    String id = UUID.randomUUID()
                    resumable["$id $name".toString()] = new ByteArrayOutputStream()
                    answer(x, 200, new byte[0], [Location: "$endpoint/upload/storage/v1/b/$bucket/o?uploadType=resumable&name=${URLEncoder.encode(name, 'UTF-8')}&upload_id=$id".toString()])
                } else if (q.uploadType == 'multipart') {
                    def text = new String(sent, 'ISO-8859-1')
                    String boundary = (x.requestHeaders.getFirst('Content-Type') =~ /boundary=([^;]+)/)[0][1]
                    def parts = text.split("--$boundary")
                    def media = parts[2]
                    int start = media.indexOf('\r\n\r\n') + 4
                    objects[at] = media.substring(start, media.length() - 2).getBytes('ISO-8859-1')
                    answer(x, 200, json(bucket, name, objects[at].length).getBytes('UTF-8'), ['Content-Type': 'application/json'])
                } else {
                    objects[at] = sent
                    answer(x, 200, json(bucket, name, sent.length).getBytes('UTF-8'), ['Content-Type': 'application/json'])
                }
            } else {
                unknown << "$x.requestMethod $x.requestURI".toString()
                answer(x, 400, '{"error":{"code":400,"message":"not here"}}'.getBytes('UTF-8'))
            }
        }
    }

    /**
     * As much of Azure Blob Storage as OpenDAL uses to read and write blobs, for one account, at {@code endpoint}: a request
     * has to come with an SAS token the store gave (only its signature is looked at), for a blob under its prefix.
     */
    static class Azure extends Store {
        final String account

        Azure(String account = 'lakeacct') { this.account = account }
        private final Map<String, Map<String, byte[]>> blocks = new ConcurrentHashMap<>()
        final List<String> unknown = new CopyOnWriteArrayList<>()

        String getEndpoint() { "http://127.0.0.1:${server.address.port}/$account" }

        String keyOf(HttpExchange x) {
            String sig = query(x).sig
            sig == null ? null : keys.values().find { it.token == sig }?.id ?: 'an unknown signature'
        }

        Map<String, String> config(String location) { return [("adls.connection-string.$account".toString()): endpoint] }

        Map<String, String> settings(Key key) {
            String host = "${account}.dfs.core.windows.net"
            String sas = "sv=2025-01-05&se=2030-01-01T00%3A00%3A00Z&sr=c&sp=${key.writes ? 'racwdl' : 'rl'}&sig=$key.token"
            return [("adls.sas-token.$host".toString()): sas, ("adls.sas-token.$account".toString()): sas, 'adls.sas-token': sas, 'adls.account-name': account,
             ("adls.sas-token-expires-at-ms.$host".toString()): "$key.expires".toString()]
        }

        void handle(HttpExchange x) {
            def q = query(x)
            byte[] sent = x.requestBody.bytes
            def blob = x.requestURI.path =~ '^/([^/]+)/([^/]+)/(.+)$'
            def container = x.requestURI.path =~ '^/([^/]+)/([^/]+)/?$'
            if (container.matches() && q.comp == 'list') {
                String base = 'abfss://' + container.group(2) + '@' + account + '.dfs.core.windows.net/'
                if (refused(x, base + (q.prefix ?: ''))) return
                def names = objects.findAll { it.key.startsWith(base + (q.prefix ?: '')) }.collect { k, v -> "<Blob><Name>${k.substring(base.length())}</Name><Properties><Content-Length>$v.length</Content-Length><Last-Modified>Tue, 15 Dec 2026 00:00:00 GMT</Last-Modified><Etag>0x1</Etag></Properties></Blob>" }
                answer(x, 200, "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>${names.join('')}</Blobs><NextMarker/></EnumerationResults>".getBytes('UTF-8'), ['Content-Type': 'application/xml'])
                return
            }
            if (!blob.matches() || blob.group(1) != account) {
                unknown << "$x.requestMethod $x.requestURI".toString()
                answer(x, 400, new byte[0])
                return
            }
            String at = 'abfss://' + blob.group(2) + '@' + account + '.dfs.core.windows.net/' + blob.group(3)
            if (refused(x, at)) return
            Map<String, String> headers = [ETag: '"0x1"', 'Last-Modified': 'Tue, 15 Dec 2026 00:00:00 GMT', 'x-ms-blob-type': 'BlockBlob', 'Accept-Ranges': 'bytes']
            switch (x.requestMethod) {
                case 'PUT':
                    if (q.comp == 'block') {
                        blocks.computeIfAbsent(at) { new ConcurrentHashMap<>() }[q.blockid] = sent
                    } else if (q.comp == 'blocklist') {
                        def ids = (new String(sent, 'UTF-8') =~ /<(?:Latest|Committed|Uncommitted)>([^<]+)</).collect { it[1] }
                        def whole = new ByteArrayOutputStream()
                        def mine = blocks.remove(at) ?: [:]
                        ids.each { whole.write(mine[it]) }
                        objects[at] = whole.toByteArray()
                    } else if (q.comp == 'appendblock') {
                        def whole = new ByteArrayOutputStream()
                        whole.write(objects[at] ?: new byte[0])
                        whole.write(sent)
                        objects[at] = whole.toByteArray()
                    } else {
                        objects[at] = sent
                    }
                    answer(x, 201, new byte[0], headers)
                    break
                case 'DELETE':
                    objects.remove(at)
                    answer(x, 202)
                    break
                default:
                    if (!read(x, at, headers)) answer(x, 404, '<?xml version="1.0"?><Error><Code>BlobNotFound</Code></Error>'.getBytes('UTF-8'), ['x-ms-error-code': 'BlobNotFound'])
            }
        }
    }

    /**
     * An Iceberg REST catalog: Iceberg's own handlers for one, over its in-memory catalog. A client signs in for a token, and each
     * time it loads a table it is given a new key for that table's files, when there is a {@link Store} to have one for.
     */
    static class Rest implements Closeable {
        final InMemoryCatalog catalog = new InMemoryCatalog()
        final Store s3
        /** how long a key lasts, in milliseconds */
        volatile long lifetime = 3_600_000L
        /** whether a key comes with the place it is for (as Iceberg 1.7 on has it), or among the table's settings, as before */
        volatile boolean withPrefix = true
        /** tables that the client may not load, those it may only read, and those it may not commit to */
        final Set<String> forbidden = ConcurrentHashMap.newKeySet(), readOnly = ConcurrentHashMap.newKeySet(), noCommits = ConcurrentHashMap.newKeySet()
        /** whether the client may list namespaces and tables */
        volatile boolean lists = true
        /** the tables loaded, in order, with the key given for each */
        final List<String> loaded = new CopyOnWriteArrayList<>()
        final Map<String, List<Key>> given = new ConcurrentHashMap<>()
        private final AtomicInteger made = new AtomicInteger()
        private final mapper
        private final HttpServer server

        Rest(String warehouse, Store s3 = null) {
            this.s3 = s3
            catalog.initialize('test', [warehouse: warehouse])
            // how the specification's JSON is written: Iceberg's, which it keeps to its package
            def m = Class.forName('org.apache.iceberg.rest.RESTObjectMapper').getDeclaredMethod('mapper')
            m.accessible = true
            mapper = m.invoke(null)
            server = serve(this.&handle)
        }

        String getUri() { "http://127.0.0.1:${server.address.port}" }

        private void json(HttpExchange x, Object body, int status = 200) {
            answer(x, status, mapper.writeValueAsBytes(body), ['Content-Type': 'application/json'])
        }

        private void error(HttpExchange x, int status, String type, String message) { json(x, [error: [message: message, type: type, code: status]], status) }

        private void handle(HttpExchange x) {
            byte[] sent = x.requestBody.bytes
            List<String> at = x.requestURI.rawPath.split('/').findAll { it }.collect { URLDecoder.decode(it, 'UTF-8') }
            def q = query(x)
            if (at == ['v1', 'oauth', 'tokens']) {
                def form = new String(sent, 'UTF-8')
                if (!form.contains('client_id=me') || !form.contains('client_secret=secret')) { json(x, [error: 'invalid_client', error_description: 'who?'], 401); return }
                json(x, [access_token: 'a-token', token_type: 'bearer', expires_in: 3600, issued_token_type: 'urn:ietf:params:oauth:token-type:access_token'])
                return
            }
            if (x.requestHeaders.getFirst('Authorization') != 'Bearer a-token') { error(x, 401, 'NotAuthorizedException', 'no token'); return }
            if (at == ['v1', 'config']) { json(x, ConfigResponse.builder().build()); return }
            try {
                route(x, at.drop(1), q, sent)
            } catch (NoSuchTableException | NoSuchNamespaceException e) {
                error(x, 404, e.class.simpleName, e.message)
            } catch (AlreadyExistsException e) {
                error(x, 409, e.class.simpleName, e.message)
            }
        }

        private void route(HttpExchange x, List<String> at, Map<String, String> q, byte[] sent) {
            String method = x.requestMethod
            def ns = at.size() > 1 ? Namespace.of(at[1].split('\u001f')) : null
            def id = at.size() > 3 ? TableIdentifier.of(ns, at[3]) : null
            if (!lists && method == 'GET' && at.size() in [1, 3]) {
                error(x, 403, 'ForbiddenException', 'you may not list')
            } else if (at.size() == 1) {
                if (method == 'POST') json(x, CatalogHandlers.createNamespace(catalog, mapper.readValue(sent, CreateNamespaceRequest)))
                else json(x, CatalogHandlers.listNamespaces(catalog, q.parent ? Namespace.of(q.parent.split('\u001f')) : Namespace.empty()))
            } else if (at.size() == 2) {
                json(x, CatalogHandlers.loadNamespace(catalog, ns))
            } else if (at.size() == 3) {
                if (method == 'POST') json(x, table(x, CatalogHandlers.createTable(catalog, ns, mapper.readValue(sent, CreateTableRequest)), TableIdentifier.of(ns, 'new')))
                else json(x, CatalogHandlers.listTables(catalog, ns))
            } else if (at.size() == 4) {
                if (method == 'POST' && id.toString() in noCommits) error(x, 403, 'ForbiddenException', "you may not change $id")
                else if (method == 'POST') json(x, table(x, CatalogHandlers.updateTable(catalog, id, mapper.readValue(sent, UpdateTableRequest)), id))
                else if (id.toString() in forbidden) error(x, 403, 'ForbiddenException', "you may not read $id")
                else {
                    loaded << id.toString()
                    json(x, table(x, CatalogHandlers.loadTable(catalog, id, RESTCatalogProperties.SnapshotMode.ALL), id))
                }
            } else {
                answer(x, 204)                     // metrics
            }
        }

        /** the answer with a key for the table's files, if the client asks to have them that way */
        private LoadTableResponse table(HttpExchange x, LoadTableResponse r, TableIdentifier id) {
            if (s3 == null || x.requestHeaders.getFirst('X-Iceberg-Access-Delegation') != 'vended-credentials') return r
            int n = made.incrementAndGet()
            String location = r.tableMetadata().location()
            def key = s3.key(n, location + '/', System.currentTimeMillis() + lifetime, !(id.toString() in readOnly))
            given.computeIfAbsent(id.toString()) { new CopyOnWriteArrayList<>() } << key
            Map<String, String> settings = s3.settings(key)
            def b = LoadTableResponse.builder().withTableMetadata(r.tableMetadata())
                    .addAllConfig(s3.config(location) + (withPrefix ? [:] : settings))
            if (withPrefix) b.addCredential(ImmutableCredential.builder().prefix(key.prefix).config(settings).build())
            b.build()
        }

        void close() {
            server.stop(0)
            catalog.close()
        }
    }
}
