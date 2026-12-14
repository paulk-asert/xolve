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
package xolve.opendal

import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.XolvePaths
import org.junit.jupiter.api.Assumptions
import org.junit.jupiter.api.Test

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.sum

/**
 * Xolve over S3 through OpenDAL, against a local S3-compatible server (SeaweedFS in Docker):
 * -Dxolve.s3.endpoint=http://127.0.0.1:9000. Dummy credentials, and OpenDAL's own credential lookup
 * off, so no real AWS credentials can be picked up from the environment.
 */
class S3Test {
    static final String ENDPOINT = System.getProperty('xolve.s3.endpoint')

    static Path bucket(String name) {
        // OpenDAL doesn't create buckets: an S3 PUT on the bucket does (the server accepts anonymous requests)
        def http = HttpClient.newHttpClient()
        http.send(HttpRequest.newBuilder(URI.create("$ENDPOINT/$name")).PUT(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.discarding())
        def uri = URI.create("s3://$name/")
        try {
            FileSystems.newFileSystem(uri, [endpoint: ENDPOINT, region: 'us-east-1', access_key_id: 'xolve', secret_access_key: 'xolve',
                                            disable_config_load: 'true', disable_ec2_metadata: 'true'])
        } catch (java.nio.file.FileSystemAlreadyExistsException ignored) { }
        XolvePaths.of(uri.toString())
    }

    @Test
    void s3ThroughOpenDal() {
        Assumptions.assumeTrue(ENDPOINT != null, 'no -Dxolve.s3.endpoint')
        OpenDalTest.data()
        Path root = bucket('xolve-test')
        Path remoteTx = OpenDalTest.upload(OpenDalTest.tx, root.resolve('tx')), remoteSales = OpenDalTest.upload(OpenDalTest.sales, root.resolve('sales'))
        assert XolvePaths.string(remoteTx) == 's3://xolve-test/tx'
        assert Files.isDirectory(remoteTx) && Files.list(remoteTx).withCloseable { it.count() } == 3
        OpenDalTest.sameAnswers(remoteTx, remoteSales)
        def fs = (OpenDalFileSystem) remoteSales.fileSystem
        fs.reads.set(0); fs.bytesRead.set(0)
        Query.parquet(remoteSales).project(region: 'region', price: 'price').aggregate(['region'], sum('price')).execute(new CpuBackend())
        println "S3: ${fs.reads.get()} ranged reads, ${fs.bytesRead.get()} bytes for 2 columns of 2 files"
    }
}
