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
package xolve.ai

import groovy.transform.CompileStatic
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.MessageTypeParser

import java.nio.file.Files
import java.nio.file.Path

/**
 * Synthetic card transactions for the fraud-scoring demo, deterministic for a given seed. Whether a
 * transaction is fraud follows a known, nonlinear rule (large amounts far from home, risky
 * merchants, night time, bursts of transactions, new accounts, the interaction of the first two,
 * and card testing: bursts of tiny amounts), drawn at random from its probability: about 3% are
 * fraud. The interactions and the night window are what a linear model can't fit. The {@code fraud} column is the
 * label, for training and for checking the model; scoring doesn't read it.
 */
@CompileStatic
class TransactionData {
    static final MessageType SCHEMA = MessageTypeParser.parseMessageType('''
        message transactions {
          required int32 id;
          required int32 region;
          required float amount;
          required int32 hour_of_day;
          required float distance;
          required float merchant_risk;
          required int32 txns_24h;
          required float account_age;
          required int32 fraud;
        }''')

    static final List<String> REGIONS = ['north', 'south', 'east', 'west', 'central', 'coast', 'mountain', 'islands']

    /** the true probability of fraud, as the generator draws it */
    static double fraudProbability(double amount, int hour, double distance, double merchantRisk, int txns24h, double accountAge, int region) {
        double za = (Math.log(amount) - 3.5d) / 1.1d
        double zd = (Math.log(distance) - 1.5d) / 1.2d
        double zt = (Math.log(txns24h) - 0.9d) / 0.6d
        double zg = (Math.log(accountAge) - 5.5d) / 1.0d
        double night = hour >= 23 || hour < 5 ? 1d : 0d
        // card testing: a burst of tiny amounts, probing whether a stolen card works
        double testing = amount < 4 && txns24h >= 4 ? 1d : 0d
        double z = -5.9d + 0.5d * za + 0.4d * zd + 3.0d * merchantRisk + 2.0d * night + 0.3d * zt - 0.7d * zg +
                2.8d * (za > 1 && zd > 1 ? 1d : 0d) + 3.5d * testing + (region == 7 ? 0.5d : 0d)
        1d / (1d + Math.exp(-z))
    }

    static Iterator<Map<String, Object>> rows(int count, long seed = 42, int firstId = 0) {
        def random = new Random(seed)
        int id = firstId
        new Iterator<Map<String, Object>>() {
            int produced = 0
            boolean hasNext() { produced < count }
            Map<String, Object> next() {
                produced++
                int region = random.nextInt(8)
                float amount = (float) Math.min(20000d, Math.max(1d, Math.exp(3.5d + 1.1d * random.nextGaussian())))
                // daytime-heavy hours
                int hour = (int) Math.floorMod((long) Math.round(14 + 4.5d * random.nextGaussian()), 24L)
                float distance = (float) Math.min(5000d, Math.max(0.1d, Math.exp(1.5d + 1.2d * random.nextGaussian())))
                float merchantRisk = (float) Math.pow(random.nextDouble(), 3)
                int txns = (int) Math.max(1L, (long) Math.floor(Math.exp(0.9d + 0.6d * random.nextGaussian())))
                float age = (float) Math.max(1d, Math.floor(Math.exp(5.5d + 1.0d * random.nextGaussian())))
                double p = fraudProbability(amount, hour, distance, merchantRisk, txns, age, region)
                [id: id++, region: region, amount: amount, hour_of_day: hour, distance: distance, merchant_risk: merchantRisk,
                 txns_24h: txns, account_age: age, fraud: random.nextDouble() < p ? 1 : 0] as Map<String, Object>
            }
        }
    }

    /** {@code files} files of {@code rowsPerFile} rows; file f uses seed {@code seed + f} */
    static List<Path> write(Path dir, int rowsPerFile, int files = 1, long seed = 42, long rowGroupBytes = 32L * 1024 * 1024) {
        Files.createDirectories(dir)
        def factory = new SimpleGroupFactory(SCHEMA)
        (0..<files).collect { int f ->
            def path = dir.resolve(String.format('part-%05d.parquet', f))
            Files.deleteIfExists(path)
            ParquetWriter writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                    .withConf(new PlainParquetConfiguration())
                    .withType(SCHEMA)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                    .withRowGroupSize(rowGroupBytes)
                    .build()
            try {
                def it = rows(rowsPerFile, seed + f, f * rowsPerFile)
                while (it.hasNext()) {
                    def r = it.next()
                    writer.write(factory.newGroup()
                            .append('id', (int) r.id).append('region', (int) r.region).append('amount', (float) r.amount)
                            .append('hour_of_day', (int) r.hour_of_day).append('distance', (float) r.distance)
                            .append('merchant_risk', (float) r.merchant_risk).append('txns_24h', (int) r.txns_24h)
                            .append('account_age', (float) r.account_age).append('fraud', (int) r.fraud))
                }
            } finally {
                writer.close()
            }
            path
        }
    }
}
